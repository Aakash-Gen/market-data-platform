"""
Core unit tests for Market Data Platform.
Tests: normalizer, deduplicator, sequence tracker, ring buffer, heap scheduler.
"""
from __future__ import annotations

import asyncio
import struct
import time
from typing import AsyncGenerator, List
from unittest.mock import AsyncMock, MagicMock

import pytest

from src.common.models import (
    EventType, FeedSource, InstrumentType, LivenessTag, NormalizedTick
)
from src.ingestion.deduplicator import LRUSet
from src.ingestion.normalizer import make_dedup_key, normalize
from src.ingestion.sequence_tracker import SequenceTracker
from src.publisher.ring_buffer import InMemoryRingBuffer
from src.replay.heap_scheduler import HeapScheduler


# ---------------------------------------------------------------------------
# Test helpers
# ---------------------------------------------------------------------------
def make_tick(
    symbol="RELIANCE",
    exchange_ts=None,
    seq=1,
    source=FeedSource.DMA,
    exchange="NSE",
    event_type=EventType.TRADE,
    last_price=2850.0,
) -> NormalizedTick:
    return NormalizedTick(
        symbol=symbol,
        instrument_type=InstrumentType.EQ,
        exchange=exchange,
        exchange_ts=time.time_ns() if exchange_ts is None else exchange_ts,
        recv_ts=time.time_ns(),
        event_type=event_type,
        sequence_no=seq,
        source=source,
        last_price=last_price,
        last_qty=100,
        dedup_key=make_dedup_key(symbol, exchange_ts or time.time_ns(), seq, source),
    )


def make_nse_cm_packet(
    msg_type=0x01,
    seq=1,
    ts_us=1710300000000000,
    symbol="RELIANCE  ",
    price_100=285050,
    qty=100,
    bid_100=285040,
    ask_100=285060,
    bid_q=500,
    ask_q=300,
) -> bytes:
    header = struct.pack(">HIQ", msg_type, seq, ts_us)
    sym_bytes = symbol.encode("ascii").ljust(12)
    prices = struct.pack(">iiiiii", price_100, qty, bid_100, ask_100, bid_q, ask_q)
    padding = b"\x00" * 14
    return header + sym_bytes + prices + padding


# ---------------------------------------------------------------------------
# Normalizer tests
# ---------------------------------------------------------------------------
class TestNormalizer:
    def test_normalize_trade(self):
        raw = make_nse_cm_packet(msg_type=0x01, seq=42, symbol="RELIANCE  ")
        tick = normalize(raw, FeedSource.DMA, "NSE_CM")
        assert tick is not None
        assert tick.symbol == "RELIANCE"
        assert tick.event_type == EventType.TRADE
        assert tick.sequence_no == 42
        assert tick.last_price == pytest.approx(2850.50)
        assert tick.last_qty == 100
        assert tick.source == FeedSource.DMA

    def test_normalize_quote(self):
        raw = make_nse_cm_packet(msg_type=0x02, seq=1)
        tick = normalize(raw, FeedSource.DMA, "NSE_CM")
        assert tick is not None
        assert tick.event_type == EventType.QUOTE

    def test_heartbeat_returns_none(self):
        raw = make_nse_cm_packet(msg_type=0xFF, seq=1)
        tick = normalize(raw, FeedSource.DMA, "NSE_CM")
        assert tick is None

    def test_malformed_packet_raises(self):
        with pytest.raises(ValueError):
            normalize(b"\x00\x01", FeedSource.DMA, "NSE_CM")

    def test_unknown_exchange_raises(self):
        raw = make_nse_cm_packet()
        with pytest.raises(ValueError, match="No parser registered"):
            normalize(raw, FeedSource.DMA, "UNKNOWN_EXCHANGE")

    def test_dedup_key_same_for_different_sources(self):
        base_ts = 1710300000000000000
        key_dma = make_dedup_key("RELIANCE", base_ts, 100, FeedSource.DMA)
        key_snap = make_dedup_key("RELIANCE", base_ts, 100, FeedSource.SNAPSHOT_A)
        assert key_dma == key_snap  # same event, different sources → same key


# ---------------------------------------------------------------------------
# Deduplicator tests (in-process LRU)
# ---------------------------------------------------------------------------
class TestLRUSet:
    def test_new_key_not_duplicate(self):
        lru = LRUSet(capacity=100)
        assert lru.test_and_set("key1") is False

    def test_existing_key_is_duplicate(self):
        lru = LRUSet(capacity=100)
        lru.test_and_set("key1")
        assert lru.test_and_set("key1") is True

    def test_capacity_eviction(self):
        lru = LRUSet(capacity=3)
        lru.test_and_set("a")
        lru.test_and_set("b")
        lru.test_and_set("c")
        lru.test_and_set("d")   # evicts "a"
        # "a" should have been evicted and is now treated as new
        assert lru.test_and_set("a") is False

    def test_different_keys_not_duplicates(self):
        lru = LRUSet(capacity=100)
        assert lru.test_and_set("key1") is False
        assert lru.test_and_set("key2") is False
        assert lru.test_and_set("key3") is False


# ---------------------------------------------------------------------------
# Sequence Tracker tests
# ---------------------------------------------------------------------------
class TestSequenceTracker:
    @pytest.mark.asyncio
    async def test_in_order_ticks_emitted(self):
        tracker = SequenceTracker()
        results = []
        for seq in [1, 2, 3, 4, 5]:
            tick = make_tick(seq=seq, exchange_ts=seq * 1000)
            async for t in tracker.process(tick):
                results.append(t.sequence_no)
        assert results == [1, 2, 3, 4, 5]

    @pytest.mark.asyncio
    async def test_out_of_order_buffered_then_emitted(self):
        tracker = SequenceTracker()
        results = []

        # Send 1, 3, 2 → expect 1, 2, 3
        for seq in [1, 3, 2]:
            tick = make_tick(seq=seq, exchange_ts=seq * 1000)
            async for t in tracker.process(tick):
                results.append(t.sequence_no)

        assert results == [1, 2, 3]

    @pytest.mark.asyncio
    async def test_late_tick_dropped(self):
        tracker = SequenceTracker()
        results = []

        # Process 1, 2, 3 normally
        for seq in [1, 2, 3]:
            tick = make_tick(seq=seq, exchange_ts=seq * 1000)
            async for t in tracker.process(tick):
                results.append(t.sequence_no)

        # Send seq=1 again (late/duplicate)
        late = make_tick(seq=1, exchange_ts=1000)
        async for t in tracker.process(late):
            results.append(t.sequence_no)

        assert results == [1, 2, 3]  # late tick not in results

    @pytest.mark.asyncio
    async def test_reset_restarts_sequence(self):
        tracker = SequenceTracker()
        tick = make_tick(seq=5, exchange_ts=5000)
        async for _ in tracker.process(tick):
            pass

        tracker.reset_feed(FeedSource.DMA, "NSE")
        results = []
        tick = make_tick(seq=1, exchange_ts=1000)
        async for t in tracker.process(tick):
            results.append(t.sequence_no)

        assert results == [1]


# ---------------------------------------------------------------------------
# Ring Buffer tests
# ---------------------------------------------------------------------------
class TestInMemoryRingBuffer:
    def test_push_and_snapshot(self):
        buf = InMemoryRingBuffer(capacity=5)
        ticks = [make_tick(seq=i, exchange_ts=i * 1000) for i in range(3)]
        for t in ticks:
            buf.push(t)
        snap = buf.snapshot()
        assert len(snap) == 3
        assert [t.sequence_no for t in snap] == [0, 1, 2]

    def test_overflow_evicts_oldest(self):
        buf = InMemoryRingBuffer(capacity=3)
        for i in range(5):
            buf.push(make_tick(seq=i, exchange_ts=i * 1000))
        snap = buf.snapshot()
        assert len(snap) == 3
        assert [t.sequence_no for t in snap] == [2, 3, 4]

    def test_snapshot_since(self):
        buf = InMemoryRingBuffer(capacity=10)
        for i in range(5):
            buf.push(make_tick(seq=i, exchange_ts=i * 1000))
        # Get ticks from ts=2000 onwards
        result = buf.snapshot_since(from_ts=2000)
        assert all(t.exchange_ts >= 2000 for t in result)
        assert len(result) == 3


# ---------------------------------------------------------------------------
# Heap Scheduler tests
# ---------------------------------------------------------------------------
class TestHeapScheduler:
    async def _make_iterator(self, ticks: List[NormalizedTick]):
        for t in ticks:
            yield t

    @pytest.mark.asyncio
    async def test_single_symbol_ordered(self):
        scheduler = HeapScheduler(speed=float("inf"))
        ticks = [make_tick(seq=i, exchange_ts=i * 1_000_000) for i in range(5)]
        await scheduler.add_symbol("RELIANCE", self._make_iterator(ticks))

        result = []
        async for t in scheduler.run():
            result.append(t.sequence_no)

        assert result == [0, 1, 2, 3, 4]

    @pytest.mark.asyncio
    async def test_multi_symbol_merge_ordered(self):
        """Ticks from two symbols interleaved by exchange_ts should come out sorted."""
        scheduler = HeapScheduler(speed=float("inf"))

        # RELIANCE: ts 1, 3, 5   INFOSYS: ts 2, 4, 6
        rel_ticks = [make_tick("RELIANCE", seq=i, exchange_ts=i * 2 - 1) for i in range(1, 4)]
        inf_ticks = [make_tick("INFOSYS", seq=i, exchange_ts=i * 2) for i in range(1, 4)]

        await scheduler.add_symbol("RELIANCE", self._make_iterator(rel_ticks))
        await scheduler.add_symbol("INFOSYS", self._make_iterator(inf_ticks))

        result = []
        async for t in scheduler.run():
            result.append(t.exchange_ts)

        # Should be sorted by exchange_ts
        assert result == sorted(result)

    @pytest.mark.asyncio
    async def test_empty_symbol_handled(self):
        scheduler = HeapScheduler(speed=float("inf"))
        await scheduler.add_symbol("EMPTY", self._make_iterator([]))

        result = []
        async for t in scheduler.run():
            result.append(t)

        assert result == []
