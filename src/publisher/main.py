"""
WebSocket Publisher service entry point.
Consumes from Kafka → pushes to ring buffer + broadcasts to WS clients.
"""
from __future__ import annotations

import asyncio
import json
import logging

from aiokafka import AIOKafkaConsumer

from src.common.config import KAFKA_BOOTSTRAP, KAFKA_TICK_TOPIC
from src.common.models import EventType, FeedSource, InstrumentType, LivenessTag, NormalizedTick
from src.publisher.ring_buffer import DistributedRingBuffer
from src.publisher.subscription_manager import SubscriptionManager
from src.publisher.websocket_server import WebSocketPublisher

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger(__name__)


def dict_to_tick(d: dict) -> NormalizedTick:
    return NormalizedTick(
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


async def kafka_consumer_loop(
    ring_buffer: DistributedRingBuffer,
    publisher: WebSocketPublisher,
):
    """Consume normalized ticks → update ring buffer + broadcast to WS clients."""
    consumer = AIOKafkaConsumer(
        KAFKA_TICK_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id="ws-publisher",
        auto_offset_reset="latest",
        enable_auto_commit=True,
        value_deserializer=lambda b: json.loads(b.decode()),
    )
    await consumer.start()
    log.info("WebSocket publisher Kafka consumer started")
    try:
        async for msg in consumer:
            tick = dict_to_tick(msg.value)
            # Update ring buffer (for future client backfills)
            await ring_buffer.push(tick)
            # Broadcast to live subscribers
            await publisher.on_tick(tick)
    finally:
        await consumer.stop()


async def main():
    ring_buffer = DistributedRingBuffer()
    await ring_buffer.connect()

    sub_manager = SubscriptionManager()
    publisher = WebSocketPublisher(sub_manager, ring_buffer)

    # Run WS server + Kafka consumer concurrently
    await asyncio.gather(
        publisher.start(),
        kafka_consumer_loop(ring_buffer, publisher),
    )


if __name__ == "__main__":
    asyncio.run(main())
