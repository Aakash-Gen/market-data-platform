"""
Ingestion service entry point.
Starts DMA + Snapshot feed readers for all configured exchanges.
Also starts a Kafka consumer that writes normalized ticks to TimescaleDB.
"""
from __future__ import annotations

import asyncio
import json
import logging

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer

from src.common.config import KAFKA_BOOTSTRAP, KAFKA_TICK_TOPIC
from src.common.models import FeedSource, NormalizedTick
from src.ingestion.deduplicator import Deduplicator
from src.ingestion.dma_feed import DMAFeedReader, SnapshotFeedReader
from src.ingestion.sequence_tracker import SequenceTracker
from src.storage.tick_store import TickStore

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger(__name__)


async def run_tick_writer(tick_store: TickStore):
    """Kafka consumer → TimescaleDB writer."""
    consumer = AIOKafkaConsumer(
        KAFKA_TICK_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id="tick-writer",
        auto_offset_reset="latest",
        enable_auto_commit=True,
        value_deserializer=lambda b: json.loads(b.decode()),
    )
    await consumer.start()
    log.info("Tick writer consumer started")
    try:
        async for msg in consumer:
            d = msg.value
            # Reconstruct minimal NormalizedTick for storage
            # (full reconstruction in production would deserialize all fields)
            from src.common.models import (
                EventType, InstrumentType, LivenessTag
            )
            tick = NormalizedTick(
                symbol=d["symbol"],
                instrument_type=InstrumentType(d["instrument_type"]),
                exchange=d["exchange"],
                exchange_ts=d["exchange_ts"],
                recv_ts=d["recv_ts"],
                event_type=EventType(d["event_type"]),
                sequence_no=d["sequence_no"],
                source=FeedSource(d["source"]),
                last_price=d.get("last_price"),
                last_qty=d.get("last_qty"),
                bid_price=d.get("bid_price"),
                ask_price=d.get("ask_price"),
                bid_qty=d.get("bid_qty"),
                ask_qty=d.get("ask_qty"),
                open_interest=d.get("open_interest"),
                volume=d.get("volume"),
                total_traded_value=d.get("total_traded_value"),
                strike=d.get("strike"),
                expiry=d.get("expiry"),
                option_type=d.get("option_type"),
                dedup_key=d.get("dedup_key", ""),
                tag=LivenessTag(d.get("tag", "LIVE")),
            )
            await tick_store.write(tick)
    finally:
        await consumer.stop()


async def main():
    # Shared components
    dedup = Deduplicator()
    await dedup.connect()

    async def gap_alert(source, exchange, from_seq, to_seq):
        log.error(f"GAP ALERT: {source}/{exchange} seq {from_seq}..{to_seq}")

    seq_tracker = SequenceTracker(gap_callback=gap_alert)

    producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP)
    await producer.start()

    tick_store = TickStore()
    await tick_store.connect()

    # Start feed readers
    readers = [
        DMAFeedReader("NSE_CM", dedup, seq_tracker, producer),
        DMAFeedReader("NSE_FO", dedup, seq_tracker, producer),
        SnapshotFeedReader("NSE_CM", "A", deduplicator=dedup, seq_tracker=seq_tracker, producer=producer),
        SnapshotFeedReader("NSE_CM", "B", deduplicator=dedup, seq_tracker=seq_tracker, producer=producer),
        SnapshotFeedReader("NSE_FO", "A", deduplicator=dedup, seq_tracker=seq_tracker, producer=producer),
        SnapshotFeedReader("NSE_FO", "B", deduplicator=dedup, seq_tracker=seq_tracker, producer=producer),
    ]

    tasks = [asyncio.create_task(r.run()) for r in readers]
    tasks.append(asyncio.create_task(run_tick_writer(tick_store)))

    log.info(f"Ingestion service started: {len(readers)} feed readers + tick writer")

    try:
        await asyncio.gather(*tasks)
    except KeyboardInterrupt:
        log.info("Shutting down ingestion service")
    finally:
        for t in tasks:
            t.cancel()
        await producer.stop()
        await dedup.close()
        await tick_store.close()


if __name__ == "__main__":
    asyncio.run(main())
