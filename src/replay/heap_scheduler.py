"""
Multi-Symbol Replay Heap Scheduler (Section 8e)
================================================
Replaying multiple symbols in wall-clock order requires a min-heap.

Problem: Given N symbols each with their own sorted tick stream,
emit ticks in global exchange_ts order at the correct replay speed.

Algorithm (min-heap merge):
  Build a min-heap of (exchange_ts, symbol, iterator).
  Each entry holds the NEXT tick to emit for that symbol.

  Pseudocode:
    heap = []
    for each symbol:
        it = tick_iterator(symbol, date)
        first_tick = next(it)
        heappush(heap, (first_tick.exchange_ts, symbol, it, first_tick))

    t_replay_start = now()
    t_data_start   = heap[0].exchange_ts

    while heap:
        (ts, sym, it, tick) = heappop(heap)

        # Compute how long to wait (wall-clock pacing)
        data_elapsed  = ts - t_data_start
        wall_elapsed  = now() - t_replay_start
        wait_ns       = data_elapsed / speed - wall_elapsed

        if wait_ns > 0:
            sleep(wait_ns / 1e9)

        emit(tick)

        # Advance this symbol's iterator
        next_tick = next(it, None)
        if next_tick:
            heappush(heap, (next_tick.exchange_ts, sym, it, next_tick))

Time complexity: O(T log N) where T = total ticks, N = number of symbols.
"""
from __future__ import annotations

import asyncio
import heapq
import logging
from dataclasses import dataclass, field
from typing import AsyncIterator, Dict, List, Optional, Tuple

from src.common.models import NormalizedTick

log = logging.getLogger(__name__)


@dataclass(order=False)
class HeapEntry:
    """
    Heap entry: (exchange_ts, tie-break counter, symbol, tick).
    tie-break counter prevents comparison of NormalizedTick objects.
    """
    exchange_ts: int
    counter: int
    symbol: str
    tick: NormalizedTick
    iterator: AsyncIterator[NormalizedTick] = field(compare=False)

    def __lt__(self, other: "HeapEntry") -> bool:
        if self.exchange_ts != other.exchange_ts:
            return self.exchange_ts < other.exchange_ts
        return self.counter < other.counter     # stable ordering


class HeapScheduler:
    """
    Multi-symbol min-heap replay scheduler.

    Usage:
        scheduler = HeapScheduler(speed=10.0)
        for symbol, iterator in symbol_iterators.items():
            await scheduler.add_symbol(symbol, iterator)
        async for tick in scheduler.run():
            publish(tick)
    """

    def __init__(self, speed: float = 1.0):
        """
        speed: replay speed multiplier.
            1.0  → real-time
            2.0  → 2x faster
            10.0 → 10x faster
            inf  → burst (no delay)
        """
        self._speed = speed
        self._heap: List[HeapEntry] = []
        self._counter = 0
        self._t_data_start: Optional[int] = None    # first tick's exchange_ts (ns)
        self._t_wall_start: Optional[float] = None  # wall clock at replay start

    async def add_symbol(self, symbol: str, iterator: AsyncIterator[NormalizedTick]):
        """
        Prime the heap with the first tick from this symbol's iterator.
        Call before run().
        """
        try:
            first_tick = await iterator.__anext__()
            entry = HeapEntry(
                exchange_ts=first_tick.exchange_ts,
                counter=self._counter,
                symbol=symbol,
                tick=first_tick,
                iterator=iterator,
            )
            heapq.heappush(self._heap, entry)
            self._counter += 1
        except StopAsyncIteration:
            log.debug(f"No ticks for symbol {symbol}")

    async def run(self) -> AsyncIterator[NormalizedTick]:
        """
        Yield ticks in global exchange_ts order at the configured speed.

        Pacing algorithm:
            data_elapsed_ns = tick.exchange_ts - first_tick.exchange_ts
            wall_elapsed_ns = (now_ns - start_ns)
            should_be_at_ns = data_elapsed_ns / speed + start_ns
            sleep_ns = should_be_at_ns - now_ns

        For burst mode (speed=inf): no sleep, emit as fast as possible.
        """
        if not self._heap:
            return

        # Initialize timing from first tick
        first = self._heap[0]
        self._t_data_start = first.exchange_ts
        self._t_wall_start = asyncio.get_event_loop().time()

        ticks_emitted = 0

        while self._heap:
            entry = heapq.heappop(self._heap)
            tick = entry.tick

            # Pace to wall clock
            await self._wait_for(tick.exchange_ts)

            yield tick
            ticks_emitted += 1

            if ticks_emitted % 10_000 == 0:
                log.debug(f"Replay: {ticks_emitted} ticks emitted, heap size={len(self._heap)}")

            # Advance this symbol's iterator
            try:
                next_tick = await entry.iterator.__anext__()
                next_entry = HeapEntry(
                    exchange_ts=next_tick.exchange_ts,
                    counter=self._counter,
                    symbol=entry.symbol,
                    tick=next_tick,
                    iterator=entry.iterator,
                )
                heapq.heappush(self._heap, next_entry)
                self._counter += 1
            except StopAsyncIteration:
                log.debug(f"Symbol {entry.symbol} exhausted")

        log.info(f"Replay complete: {ticks_emitted} ticks emitted")

    async def _wait_for(self, exchange_ts: int):
        """
        Sleep until the wall-clock matches exchange_ts at current speed.
        No-op for burst mode.
        """
        if self._speed == float("inf"):
            await asyncio.sleep(0)  # yield to event loop
            return

        now_ns = asyncio.get_event_loop().time() * 1e9
        data_elapsed_ns = exchange_ts - self._t_data_start
        wall_target_ns = self._t_wall_start * 1e9 + data_elapsed_ns / self._speed
        sleep_ns = wall_target_ns - now_ns

        if sleep_ns > 1_000_000:    # > 1ms, worth sleeping
            await asyncio.sleep(sleep_ns / 1e9)

    def remaining_symbols(self) -> int:
        return len(self._heap)

    def set_speed(self, speed: float):
        """Dynamically adjust replay speed (resets wall-clock anchor)."""
        log.info(f"Replay speed changed: {self._speed}x → {speed}x")
        if self._heap:
            # Reset timing anchor to current position
            current_ts = self._heap[0].exchange_ts
            self._t_data_start = current_ts
            self._t_wall_start = asyncio.get_event_loop().time()
        self._speed = speed
