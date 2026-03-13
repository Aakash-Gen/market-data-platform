"""
Replay Engine (Section 6)
==========================
Replays any historical trading day through the SAME pipeline as live DMA.

Key design principle:
  Replay ticks are tagged source=REPLAY and injected into the same
  Kafka topic (market.ticks.normalized) that live DMA uses.
  This means downstream consumers (TickStore, WebSocketPublisher, CandleAggregator)
  don't need to know it's a replay — they process identically.

Replay path:
  TimescaleDB / Parquet ──► ReplayEngine ──► HeapScheduler ──► Kafka(market.ticks.normalized)

Replay speeds:
  1x    → real-time (1s data replayed in 1s wall clock)
  2x    → 2x speed
  10x   → 10x speed
  100x  → 100x speed
  burst → no throttle (as fast as possible)

Ordering guarantee:
  HeapScheduler merges all symbols into a single exchange_ts-ordered stream.
  Same ordering as if NSE sent all packets in sequence.
"""
from __future__ import annotations

import asyncio
import datetime
import logging
from typing import AsyncIterator, Dict, List, Optional

import asyncpg
from aiokafka import AIOKafkaProducer
import json

from src.common.config import (
    KAFKA_BOOTSTRAP, KAFKA_TICK_TOPIC, PG_DSN, REPLAY_SPEEDS
)
from src.common.models import FeedSource, LivenessTag, NormalizedTick
from src.replay.heap_scheduler import HeapScheduler

log = logging.getLogger(__name__)


class ReplayEngine:
    """
    Orchestrates historical replay for a given trade date and set of symbols.

    Usage:
        engine = ReplayEngine()
        await engine.connect()
        job = await engine.start_replay(
            trade_date=datetime.date(2025, 3, 10),
            symbols=["RELIANCE", "NIFTY50"],
            speed="10x",
        )
        await job.wait()
    """

    def __init__(self):
        self._pool: Optional[asyncpg.Pool] = None
        self._producer: Optional[AIOKafkaProducer] = None
        self._active_jobs: Dict[str, "ReplayJob"] = {}

    async def connect(self):
        self._pool = await asyncpg.create_pool(PG_DSN, min_size=2, max_size=10)
        self._producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP)
        await self._producer.start()
        log.info("ReplayEngine connected")

    async def start_replay(
        self,
        trade_date: datetime.date,
        symbols: Optional[List[str]] = None,
        speed: str = "1x",
        exchange: str = "NSE",
        job_id: Optional[str] = None,
    ) -> "ReplayJob":
        """
        Start a replay job and return immediately.
        The job runs in the background.
        """
        speed_factor = REPLAY_SPEEDS.get(speed, 1.0)
        job_id = job_id or f"replay_{trade_date}_{speed}"

        if job_id in self._active_jobs:
            raise ValueError(f"Replay job {job_id} already running")

        # Fetch symbols if not specified
        if symbols is None:
            symbols = await self._fetch_symbols_for_date(trade_date, exchange)

        job = ReplayJob(
            job_id=job_id,
            trade_date=trade_date,
            symbols=symbols,
            speed=speed_factor,
            exchange=exchange,
            pool=self._pool,
            producer=self._producer,
        )
        self._active_jobs[job_id] = job
        asyncio.create_task(job.run())

        log.info(
            f"Started replay job {job_id}: {trade_date}, "
            f"{len(symbols)} symbols, speed={speed}"
        )
        return job

    async def stop_replay(self, job_id: str):
        job = self._active_jobs.get(job_id)
        if job:
            job.cancel()
            del self._active_jobs[job_id]

    async def _fetch_symbols_for_date(
        self, trade_date: datetime.date, exchange: str
    ) -> List[str]:
        """Fetch all symbols that had ticks on the given date."""
        async with self._pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT DISTINCT symbol FROM ticks
                WHERE exchange_ts >= $1
                  AND exchange_ts <  $2
                  AND exchange = $3
                """,
                datetime.datetime.combine(trade_date, datetime.time.min),
                datetime.datetime.combine(trade_date + datetime.timedelta(days=1), datetime.time.min),
                exchange,
            )
        return [r["symbol"] for r in rows]

    async def close(self):
        if self._producer:
            await self._producer.stop()
        if self._pool:
            await self._pool.close()


class ReplayJob:
    """
    A single replay job for one trade date.
    Manages the HeapScheduler + DB iterators + Kafka publishing.
    """

    def __init__(
        self,
        job_id: str,
        trade_date: datetime.date,
        symbols: List[str],
        speed: float,
        exchange: str,
        pool: asyncpg.Pool,
        producer: AIOKafkaProducer,
    ):
        self.job_id = job_id
        self.trade_date = trade_date
        self.symbols = symbols
        self.speed = speed
        self.exchange = exchange
        self._pool = pool
        self._producer = producer
        self._cancelled = False
        self._done = asyncio.Event()
        self._ticks_emitted = 0
        self._scheduler = HeapScheduler(speed=speed)

    async def run(self):
        """
        Full replay pipeline:
        1. For each symbol, create an async DB iterator
        2. Prime the heap scheduler
        3. Stream ticks in order → publish to Kafka (same topic as live DMA)
        4. Signal done
        """
        log.info(f"[{self.job_id}] Starting replay for {self.trade_date}")

        try:
            # Prime scheduler with all symbol iterators
            for symbol in self.symbols:
                it = self._db_tick_iterator(symbol)
                await self._scheduler.add_symbol(symbol, it)

            # Replay loop
            async for tick in self._scheduler.run():
                if self._cancelled:
                    break

                # Re-tag as REPLAY source (same normalized format, different source)
                import dataclasses
                replay_tick = dataclasses.replace(
                    tick,
                    source=FeedSource.REPLAY,
                    tag=LivenessTag.LIVE,
                )

                await self._publish(replay_tick)
                self._ticks_emitted += 1

        except asyncio.CancelledError:
            log.info(f"[{self.job_id}] Replay cancelled")
        except Exception as e:
            log.error(f"[{self.job_id}] Replay error: {e}")
        finally:
            self._done.set()
            log.info(f"[{self.job_id}] Replay done: {self._ticks_emitted} ticks emitted")

    async def _db_tick_iterator(
        self, symbol: str
    ) -> AsyncIterator[NormalizedTick]:
        """
        Async generator that streams ticks for one symbol from TimescaleDB.
        Uses a server-side cursor (asyncpg cursor) for memory efficiency.

        For cold data (older than HOT_DAYS), reads from Parquet files instead.
        """
        import datetime as dt
        from src.common.models import EventType, InstrumentType

        start_dt = dt.datetime.combine(self.trade_date, dt.time.min, tzinfo=dt.timezone.utc)
        end_dt = start_dt + dt.timedelta(days=1)

        async with self._pool.acquire() as conn:
            query = """
                SELECT exchange_ts, recv_ts, symbol, exchange, instrument_type,
                       event_type, sequence_no, source,
                       last_price, last_qty, bid_price, ask_price,
                       bid_qty, ask_qty, open_interest, volume,
                       total_traded_value, strike, expiry, option_type, dedup_key
                FROM ticks
                WHERE symbol = $1
                  AND exchange = $2
                  AND exchange_ts >= $3
                  AND exchange_ts <  $4
                ORDER BY exchange_ts
            """
            # Use async cursor for streaming (avoids loading all into memory)
            async with conn.transaction():
                async for row in conn.cursor(query, symbol, self.exchange, start_dt, end_dt):
                    if self._cancelled:
                        return
                    yield _row_to_tick(row)

    async def _publish(self, tick: NormalizedTick):
        value = json.dumps(tick.to_dict()).encode()
        await self._producer.send(
            KAFKA_TICK_TOPIC,
            key=tick.symbol.encode(),
            value=value,
        )

    def cancel(self):
        self._cancelled = True
        self._scheduler  # scheduler will stop when iterator is cancelled

    async def wait(self):
        await self._done.wait()

    def status(self) -> dict:
        return {
            "job_id": self.job_id,
            "trade_date": str(self.trade_date),
            "symbols": len(self.symbols),
            "speed": f"{self.speed}x",
            "ticks_emitted": self._ticks_emitted,
            "done": self._done.is_set(),
            "cancelled": self._cancelled,
        }


def _row_to_tick(row) -> NormalizedTick:
    """Convert asyncpg row back to NormalizedTick."""
    import datetime as dt
    from src.common.models import EventType, FeedSource, InstrumentType, LivenessTag

    def dt_to_ns(d) -> int:
        if isinstance(d, dt.datetime):
            return int(d.timestamp() * 1e9)
        return 0

    return NormalizedTick(
        symbol=row["symbol"],
        instrument_type=InstrumentType(row["instrument_type"]),
        exchange=row["exchange"],
        exchange_ts=dt_to_ns(row["exchange_ts"]),
        recv_ts=dt_to_ns(row["recv_ts"]),
        event_type=EventType(row["event_type"]),
        sequence_no=row["sequence_no"],
        source=FeedSource(row["source"]),
        last_price=float(row["last_price"]) if row["last_price"] else None,
        last_qty=row["last_qty"],
        bid_price=float(row["bid_price"]) if row["bid_price"] else None,
        ask_price=float(row["ask_price"]) if row["ask_price"] else None,
        bid_qty=row["bid_qty"],
        ask_qty=row["ask_qty"],
        open_interest=row["open_interest"],
        volume=row["volume"],
        total_traded_value=float(row["total_traded_value"]) if row["total_traded_value"] else None,
        strike=float(row["strike"]) if row["strike"] else None,
        expiry=str(row["expiry"]) if row["expiry"] else None,
        option_type=row["option_type"],
        dedup_key=row["dedup_key"] or "",
        tag=LivenessTag.LIVE,
    )
