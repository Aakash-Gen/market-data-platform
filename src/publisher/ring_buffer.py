"""
Ring Buffer for WebSocket Backfill (Section 8d)
================================================
When a WebSocket client connects at time T, they need all ticks
from T0 (market open = 09:15 IST) to T.

Strategy: keep an in-memory ring buffer per symbol holding the last
RING_BUFFER_SIZE ticks. On connect, drain the ring buffer first
(backfill), then switch to live stream.

Pseudocode:
    class RingBuffer:
        buf[0..N-1]      circular array
        head             write pointer (mod N)
        count            total items (≤ N)

        function push(item):
            buf[head % N] = item
            head = (head + 1) % N
            count = min(count + 1, N)

        function snapshot():
            # returns items in insertion order (oldest → newest)
            if count < N:
                return buf[0..count-1]
            else:
                return buf[head..N-1] + buf[0..head-1]

Design:
- Per-symbol ring buffers stored in Redis as a LIST with LTRIM to cap size.
- In-memory Python deque as L1 cache (faster, no network round-trip for small windows).
- Redis acts as shared backfill store across multiple WebSocket server replicas.
"""
from __future__ import annotations

import asyncio
import json
import logging
from collections import deque
from typing import List, Optional

import redis.asyncio as aioredis

from src.common.config import REDIS_URL, RING_BUFFER_SIZE
from src.common.models import NormalizedTick

log = logging.getLogger(__name__)


class InMemoryRingBuffer:
    """
    Single-symbol ring buffer backed by collections.deque (maxlen = capacity).
    Thread-safe for asyncio (single-threaded event loop).
    """

    def __init__(self, capacity: int = RING_BUFFER_SIZE):
        self._buf: deque[NormalizedTick] = deque(maxlen=capacity)
        self._capacity = capacity

    def push(self, tick: NormalizedTick):
        """
        Append tick; oldest auto-evicted when full (deque maxlen behavior).
        O(1) amortized.
        """
        self._buf.append(tick)

    def snapshot(self) -> List[NormalizedTick]:
        """
        Return all buffered ticks in chronological order (oldest → newest).
        O(n) copy — only called on client connect, not hot path.
        """
        return list(self._buf)

    def snapshot_since(self, from_ts: int) -> List[NormalizedTick]:
        """Return ticks with exchange_ts >= from_ts."""
        return [t for t in self._buf if t.exchange_ts >= from_ts]

    def __len__(self) -> int:
        return len(self._buf)


class DistributedRingBuffer:
    """
    Redis-backed ring buffer for multi-replica WebSocket servers.
    Each symbol maps to a Redis key: ringbuf:{symbol}
    Stored as a Redis LIST with LPUSH + LTRIM (keep newest N).

    Serialization: JSON (can switch to msgpack for prod)
    """

    def __init__(self, capacity: int = RING_BUFFER_SIZE):
        self._redis: Optional[aioredis.Redis] = None
        self._capacity = capacity
        # L1 in-memory cache per symbol
        self._l1: dict[str, InMemoryRingBuffer] = {}

    async def connect(self):
        self._redis = await aioredis.from_url(
            REDIS_URL, encoding="utf-8", decode_responses=True
        )
        log.info("DistributedRingBuffer connected to Redis")

    def _redis_key(self, symbol: str) -> str:
        return f"ringbuf:{symbol}"

    async def push(self, tick: NormalizedTick):
        """Push to L1 cache and Redis."""
        # L1
        if tick.symbol not in self._l1:
            self._l1[tick.symbol] = InMemoryRingBuffer(self._capacity)
        self._l1[tick.symbol].push(tick)

        # Redis (fire-and-forget, non-critical path)
        if self._redis:
            try:
                key = self._redis_key(tick.symbol)
                payload = json.dumps(tick.to_dict())
                pipe = self._redis.pipeline()
                pipe.lpush(key, payload)
                pipe.ltrim(key, 0, self._capacity - 1)
                await pipe.execute()
            except Exception as e:
                log.debug(f"Ring buffer Redis push failed: {e}")

    async def snapshot(self, symbol: str) -> List[dict]:
        """
        Get backfill snapshot for a symbol.
        Returns list of tick dicts in chronological order (oldest → newest).
        """
        # Try L1 first (same replica)
        if symbol in self._l1:
            ticks = self._l1[symbol].snapshot()
            return [t.to_dict() for t in ticks]

        # Fall back to Redis (other replicas wrote here)
        if self._redis:
            try:
                key = self._redis_key(symbol)
                items = await self._redis.lrange(key, 0, -1)
                # Redis LPUSH prepends → list is newest-first → reverse
                ticks = [json.loads(i) for i in reversed(items)]
                return ticks
            except Exception as e:
                log.warning(f"Ring buffer Redis snapshot failed: {e}")

        return []

    async def snapshot_since(self, symbol: str, from_ts: int) -> List[dict]:
        """Return only ticks from from_ts onwards."""
        all_ticks = await self.snapshot(symbol)
        return [t for t in all_ticks if t["exchange_ts"] >= from_ts]

    async def close(self):
        if self._redis:
            await self._redis.close()
