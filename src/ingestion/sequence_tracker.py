"""
Sequence Gap Detection & Ordering (Section 8c)
===============================================
Each feed (DMA, Snap-A, Snap-B) carries a monotonically increasing sequence_no.
A gap means we missed packets → need to re-request or failover.

State per (feed_source, exchange):
    expected_seq: int       # next expected sequence number
    reorder_buf:  dict      # {seq: tick} for out-of-order arrivals
    gap_timer:    float     # time we first noticed the gap

Pseudocode (ordering + gap detection):

    function on_tick(tick, tracker):
        seq = tick.sequence_no
        src = tick.source

        if seq == tracker[src].expected:
            emit(tick)
            tracker[src].expected += 1
            drain_reorder_buffer(tracker, src)

        elif seq > tracker[src].expected:
            # Gap detected: seq > expected
            gap_size = seq - tracker[src].expected
            tracker[src].reorder_buf[seq] = tick
            if gap_timer not started:
                start_timer(src)
            if timer_expired(src, REORDER_WINDOW_MS):
                alert_gap(src, tracker[src].expected, seq)
                tracker[src].expected = seq + 1   # skip gap
                emit(tick)
                drain_reorder_buffer(tracker, src)

        else:   # seq < expected → late duplicate, drop
            discard(tick)

    function drain_reorder_buffer(tracker, src):
        while tracker[src].expected in tracker[src].reorder_buf:
            buffered = tracker[src].reorder_buf.pop(tracker[src].expected)
            emit(buffered)
            tracker[src].expected += 1
"""
from __future__ import annotations

import asyncio
import logging
import time
from collections import defaultdict
from dataclasses import dataclass, field
from typing import AsyncIterator, Dict, List, Optional

from src.common.config import SEQ_GAP_ALERT_THRESHOLD, SEQ_REORDER_WINDOW_MS
from src.common.models import FeedSource, NormalizedTick

log = logging.getLogger(__name__)


@dataclass
class FeedState:
    expected_seq: int = 0
    reorder_buf: Dict[int, NormalizedTick] = field(default_factory=dict)
    gap_start_time: Optional[float] = None      # wall time when gap first observed
    gap_alerts: int = 0
    ticks_processed: int = 0
    ticks_dropped: int = 0


class SequenceTracker:
    """
    Per-feed sequence tracker with reorder buffer and gap alerting.

    Each (source, exchange) pair has independent state so DMA gaps
    don't affect snapshot feed tracking.
    """

    def __init__(self, gap_callback=None):
        # key: (FeedSource, exchange_str)
        self._state: Dict[tuple, FeedState] = defaultdict(FeedState)
        self._gap_callback = gap_callback   # async fn(source, exchange, from_seq, to_seq)
        self._reorder_window = SEQ_REORDER_WINDOW_MS / 1_000.0  # to seconds

    def _key(self, tick: NormalizedTick) -> tuple:
        return (tick.source, tick.exchange)

    async def process(self, tick: NormalizedTick) -> AsyncIterator[NormalizedTick]:
        """
        Feed a raw tick in; yields ordered, deduplicated ticks.
        This is an async generator so callers use:  async for t in tracker.process(tick)
        """
        key = self._key(tick)
        state = self._state[key]
        seq = tick.sequence_no

        if state.expected_seq == 0:
            # First tick on this feed — initialize
            state.expected_seq = seq

        if seq == state.expected_seq:
            # In-order: emit and advance
            yield tick
            state.expected_seq += 1
            state.ticks_processed += 1
            state.gap_start_time = None  # clear any gap timer
            async for buffered in self._drain(state):
                yield buffered

        elif seq > state.expected_seq:
            # Out-of-order or gap: buffer
            gap = seq - state.expected_seq
            state.reorder_buf[seq] = tick

            if state.gap_start_time is None:
                state.gap_start_time = time.monotonic()
                log.warning(
                    f"[{tick.source}/{tick.exchange}] Gap detected: "
                    f"expected={state.expected_seq} got={seq} gap={gap}"
                )

            # Check if reorder window expired
            elapsed = time.monotonic() - state.gap_start_time
            if elapsed >= self._reorder_window and gap > SEQ_GAP_ALERT_THRESHOLD:
                state.gap_alerts += 1
                log.error(
                    f"[{tick.source}/{tick.exchange}] Gap unresolved after "
                    f"{elapsed*1000:.0f}ms — skipping seq {state.expected_seq}..{seq-1}"
                )
                if self._gap_callback:
                    asyncio.create_task(
                        self._gap_callback(tick.source, tick.exchange,
                                           state.expected_seq, seq)
                    )
                state.expected_seq = seq + 1   # skip the gap
                state.gap_start_time = None
                state.ticks_processed += 1
                yield tick
                async for buffered in self._drain(state):
                    yield buffered

        else:
            # seq < expected → late / already processed → drop silently
            state.ticks_dropped += 1
            log.debug(
                f"[{tick.source}/{tick.exchange}] Late tick dropped: "
                f"seq={seq} expected={state.expected_seq}"
            )

    async def _drain(self, state: FeedState) -> AsyncIterator[NormalizedTick]:
        """Drain contiguous entries from the reorder buffer."""
        while state.expected_seq in state.reorder_buf:
            buffered = state.reorder_buf.pop(state.expected_seq)
            yield buffered
            state.expected_seq += 1
            state.ticks_processed += 1

    def stats(self) -> dict:
        out = {}
        for (src, exch), s in self._state.items():
            out[f"{src}/{exch}"] = {
                "expected_seq": s.expected_seq,
                "reorder_buf_size": len(s.reorder_buf),
                "gap_alerts": s.gap_alerts,
                "ticks_processed": s.ticks_processed,
                "ticks_dropped": s.ticks_dropped,
            }
        return out

    def reset_feed(self, source: FeedSource, exchange: str):
        """Call on reconnect to reset state for a feed."""
        key = (source, exchange)
        log.info(f"Resetting sequence tracker for {source}/{exchange}")
        self._state[key] = FeedState()
