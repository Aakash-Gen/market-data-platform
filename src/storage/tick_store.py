"""
Tick Store — async TimescaleDB writer and reader
=================================================
Writer: batch-inserts normalized ticks (from Kafka consumer) into the ticks hypertable.
Reader: supports time-range queries and candle fetching for the Historical API.

Design:
  - Uses asyncpg connection pool (10–50 connections)
  - Batches writes: accumulate up to BATCH_SIZE ticks or FLUSH_INTERVAL_MS, whichever comes first
  - Uses COPY FROM for bulk inserts (10-100x faster than INSERT)
  - Candles served from materialized views (candles_1m, candles_5m)
"""
from __future__ import annotations

import asyncio
import logging
import time
from typing import List, Optional

import asyncpg

from src.common.config import HOT_DAYS, PG_DSN
from src.common.models import Candle, NormalizedTick

log = logging.getLogger(__name__)

BATCH_SIZE = 500                # ticks per COPY batch
FLUSH_INTERVAL_MS = 100         # ms — flush even if batch not full
MAX_POOL_SIZE = 50


class TickStore:
    """
    Async TimescaleDB tick store.

    Write path:  tick → _buffer → (batch flush) → COPY to ticks table
    Read path:   HTTP request → asyncpg query → rows → response models
    """

    def __init__(self):
        self._pool: Optional[asyncpg.Pool] = None
        self._buffer: List[NormalizedTick] = []
        self._last_flush = time.monotonic()
        self._stats = {"batches_written": 0, "ticks_written": 0, "write_errors": 0}

    async def connect(self):
        self._pool = await asyncpg.create_pool(
            PG_DSN,
            min_size=5,
            max_size=MAX_POOL_SIZE,
            command_timeout=30,
        )
        log.info("TickStore connected to TimescaleDB")
        asyncio.create_task(self._flush_loop())

    # ------------------------------------------------------------------
    # Write path
    # ------------------------------------------------------------------
    async def write(self, tick: NormalizedTick):
        """Buffer a tick; flush when batch is full or interval elapsed."""
        self._buffer.append(tick)
        if len(self._buffer) >= BATCH_SIZE:
            await self._flush()

    async def _flush_loop(self):
        """Background task: flush on FLUSH_INTERVAL_MS even if batch not full."""
        while True:
            await asyncio.sleep(FLUSH_INTERVAL_MS / 1000)
            elapsed_ms = (time.monotonic() - self._last_flush) * 1000
            if self._buffer and elapsed_ms >= FLUSH_INTERVAL_MS:
                await self._flush()

    async def _flush(self):
        if not self._buffer:
            return
        batch = self._buffer[:]
        self._buffer.clear()
        self._last_flush = time.monotonic()

        try:
            await self._copy_batch(batch)
            self._stats["ticks_written"] += len(batch)
            self._stats["batches_written"] += 1
        except Exception as e:
            self._stats["write_errors"] += 1
            log.error(f"Batch write failed ({len(batch)} ticks): {e}")
            # Re-queue for retry (simple once; production would use DLQ)
            self._buffer[:0] = batch

    async def _copy_batch(self, ticks: List[NormalizedTick]):
        """
        Use asyncpg COPY for high-throughput bulk insert.
        Equivalent to PostgreSQL COPY ticks FROM STDIN WITH (FORMAT binary).
        """
        async with self._pool.acquire() as conn:
            await conn.copy_records_to_table(
                "ticks",
                records=[_tick_to_row(t) for t in ticks],
                columns=[
                    "exchange_ts", "recv_ts", "symbol", "exchange",
                    "instrument_type", "event_type", "sequence_no", "source",
                    "dedup_key", "last_price", "last_qty", "bid_price",
                    "ask_price", "bid_qty", "ask_qty", "open_interest",
                    "volume", "total_traded_value", "strike", "expiry",
                    "option_type",
                ],
            )

    # ------------------------------------------------------------------
    # Read path — ticks
    # ------------------------------------------------------------------
    async def fetch_ticks(
        self,
        symbol: str,
        exchange: str,
        from_ts: int,   # epoch nanoseconds
        to_ts: int,
        event_type: Optional[str] = None,
        limit: int = 10_000,
    ) -> List[dict]:
        """
        Fetch ticks for a symbol in a time range.
        from_ts / to_ts are epoch nanoseconds (exchange_ts).

        Query plan:
          Index Scan on idx_ticks_sym_ts → chunk pruning by TimescaleDB
          Very fast for single-day ranges (single chunk).
        """
        query = """
            SELECT
                extract(epoch FROM exchange_ts)::bigint * 1000000000 AS exchange_ts_ns,
                extract(epoch FROM recv_ts)::bigint * 1000000000 AS recv_ts_ns,
                symbol, exchange, instrument_type, event_type,
                sequence_no, source, last_price, last_qty,
                bid_price, ask_price, bid_qty, ask_qty,
                open_interest, volume, strike, expiry, option_type
            FROM ticks
            WHERE symbol = $1
              AND exchange = $2
              AND exchange_ts >= to_timestamp($3 / 1e9)
              AND exchange_ts <  to_timestamp($4 / 1e9)
              {event_filter}
            ORDER BY exchange_ts
            LIMIT $5
        """
        event_filter = "AND event_type = $6" if event_type else ""
        query = query.format(event_filter=event_filter)

        async with self._pool.acquire() as conn:
            args = [symbol, exchange, from_ts, to_ts, limit]
            if event_type:
                args.append(event_type)
            rows = await conn.fetch(query, *args)
        return [dict(r) for r in rows]

    # ------------------------------------------------------------------
    # Read path — candles
    # ------------------------------------------------------------------
    async def fetch_candles(
        self,
        symbol: str,
        exchange: str,
        from_ts: int,
        to_ts: int,
        resolution: int = 60,   # seconds: 60=1m, 300=5m
    ) -> List[Candle]:
        """
        Fetch OHLCV candles from the materialized views.
        resolution=60  → candles_1m
        resolution=300 → candles_5m
        """
        view = "candles_1m" if resolution == 60 else "candles_5m"
        query = f"""
            SELECT
                extract(epoch FROM bucket)::bigint * 1000000000 AS open_ts_ns,
                extract(epoch FROM bucket + INTERVAL '{resolution} seconds')::bigint * 1000000000 AS close_ts_ns,
                symbol, exchange,
                open, high, low, close, volume, oi, tick_count
            FROM {view}
            WHERE symbol = $1
              AND exchange = $2
              AND bucket >= to_timestamp($3 / 1e9)
              AND bucket <  to_timestamp($4 / 1e9)
            ORDER BY bucket
        """
        async with self._pool.acquire() as conn:
            rows = await conn.fetch(query, symbol, exchange, from_ts, to_ts)

        return [
            Candle(
                symbol=r["symbol"],
                exchange=r["exchange"],
                resolution_sec=resolution,
                open_ts=r["open_ts_ns"],
                close_ts=r["close_ts_ns"],
                open=float(r["open"] or 0),
                high=float(r["high"] or 0),
                low=float(r["low"] or 0),
                close=float(r["close"] or 0),
                volume=int(r["volume"] or 0),
                oi=r["oi"],
                tick_count=r["tick_count"],
            )
            for r in rows
        ]

    # ------------------------------------------------------------------
    # Instrument search
    # ------------------------------------------------------------------
    async def search_instruments(
        self, query: str, exchange: Optional[str] = None, limit: int = 20
    ) -> List[dict]:
        """
        Fuzzy search on symbol using pg_trgm.
        Supports partial matches: "RELIAN" → RELIANCE, "NIFTY" → NIFTY50/BANKNIFTY
        """
        sql = """
            SELECT symbol, isin, instrument_type, exchange, lot_size,
                   tick_size, strike, expiry, option_type, underlying
            FROM instruments
            WHERE symbol % $1
              AND is_active = TRUE
              {exchange_filter}
            ORDER BY similarity(symbol, $1) DESC
            LIMIT $2
        """
        exchange_filter = "AND exchange = $3" if exchange else ""
        sql = sql.format(exchange_filter=exchange_filter)

        async with self._pool.acquire() as conn:
            args = [query, limit]
            if exchange:
                args.append(exchange)
            rows = await conn.fetch(sql, *args)
        return [dict(r) for r in rows]

    def stats(self) -> dict:
        return self._stats

    async def close(self):
        if self._pool:
            await self._pool.close()


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def _tick_to_row(t: NormalizedTick) -> tuple:
    from datetime import datetime, timezone
    import datetime as dt

    def ns_to_dt(ns: int) -> datetime:
        return datetime.fromtimestamp(ns / 1e9, tz=timezone.utc)

    expiry = dt.date.fromisoformat(t.expiry) if t.expiry else None

    return (
        ns_to_dt(t.exchange_ts),
        ns_to_dt(t.recv_ts),
        t.symbol,
        t.exchange,
        t.instrument_type.value,
        t.event_type.value,
        t.sequence_no,
        t.source.value,
        t.dedup_key,
        t.last_price,
        t.last_qty,
        t.bid_price,
        t.ask_price,
        t.bid_qty,
        t.ask_qty,
        t.open_interest,
        t.volume,
        t.total_traded_value,
        t.strike,
        expiry,
        t.option_type,
    )
