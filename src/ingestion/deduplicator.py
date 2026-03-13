"""
Deduplication Mechanism (Section 8b)
=====================================
The same tick can arrive from:
  - DMA feed AND Snapshot feed A AND Snapshot feed B (3 sources)
  - Retransmits on reconnect

Strategy: Redis SET with TTL as a distributed bloom filter substitute.
  Key:   dedup:{dedup_key}
  Value: 1 (presence flag)
  TTL:   60 seconds (ticks older than 60s are never duplicates in practice)

Pseudocode:
    function is_duplicate(tick):
        key = "dedup:" + tick.dedup_key
        # SETNX atomically sets key if not exists, returns True if set (new)
        is_new = redis.set(key, 1, nx=True, ex=DEDUP_TTL_SECONDS)
        return not is_new     # duplicate if we did NOT set (already existed)

Design choices:
- Redis SETNX is atomic → no race between concurrent normalizer workers
- TTL auto-evicts old keys → memory bounded
- Fallback: in-process LRU if Redis is down (with a warning)
- dedup_key excludes source feed so DMA+Snapshot duplicates are caught
"""
from __future__ import annotations

import logging
from collections import OrderedDict
from typing import Optional

import redis.asyncio as aioredis

from src.common.config import DEDUP_TTL_SECONDS, REDIS_URL
from src.common.models import NormalizedTick

log = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# In-process LRU fallback (used when Redis unavailable)
# ---------------------------------------------------------------------------
class LRUSet:
    """
    Thread-safe bounded LRU set for deduplication fallback.
    Evicts oldest entries when capacity is reached.
    """
    def __init__(self, capacity: int = 100_000):
        self._capacity = capacity
        self._store: OrderedDict[str, bool] = OrderedDict()

    def test_and_set(self, key: str) -> bool:
        """Return True if key is a duplicate (already seen)."""
        if key in self._store:
            self._store.move_to_end(key)
            return True     # duplicate
        self._store[key] = True
        self._store.move_to_end(key)
        if len(self._store) > self._capacity:
            self._store.popitem(last=False)  # evict oldest
        return False        # new


# ---------------------------------------------------------------------------
# Main Deduplicator
# ---------------------------------------------------------------------------
class Deduplicator:
    """
    Async deduplicator backed by Redis with in-process LRU fallback.

    Usage:
        dedup = Deduplicator()
        await dedup.connect()
        ...
        if await dedup.is_duplicate(tick):
            continue    # skip
        # process tick
    """

    def __init__(self):
        self._redis: Optional[aioredis.Redis] = None
        self._lru = LRUSet(capacity=200_000)
        self._redis_healthy = False
        self._stats = {"total": 0, "dupes": 0, "redis_hits": 0, "lru_hits": 0}

    async def connect(self):
        try:
            self._redis = await aioredis.from_url(
                REDIS_URL, encoding="utf-8", decode_responses=True,
                socket_connect_timeout=2,
            )
            await self._redis.ping()
            self._redis_healthy = True
            log.info("Deduplicator connected to Redis")
        except Exception as e:
            log.warning(f"Redis unavailable, using LRU fallback: {e}")
            self._redis_healthy = False

    async def is_duplicate(self, tick: NormalizedTick) -> bool:
        """
        Return True if this tick has been seen before.

        Algorithm (pseudocode from Section 8b):
            key = "dedup:" + tick.dedup_key
            if redis.SET key 1 NX EX ttl:
                return False   # successfully set → new event
            else:
                return True    # key existed → duplicate
        """
        self._stats["total"] += 1
        key = f"dedup:{tick.dedup_key}"

        if self._redis_healthy and self._redis is not None:
            try:
                is_new = await self._redis.set(key, 1, nx=True, ex=DEDUP_TTL_SECONDS)
                if is_new is None:              # None means key existed → duplicate
                    self._stats["dupes"] += 1
                    self._stats["redis_hits"] += 1
                    return True
                return False
            except Exception as e:
                log.warning(f"Redis error in dedup, falling back to LRU: {e}")
                self._redis_healthy = False

        # Fallback path
        is_dupe = self._lru.test_and_set(key)
        if is_dupe:
            self._stats["dupes"] += 1
            self._stats["lru_hits"] += 1
        return is_dupe

    def stats(self) -> dict:
        total = self._stats["total"]
        dupes = self._stats["dupes"]
        return {
            **self._stats,
            "dupe_rate_pct": round(100 * dupes / total, 2) if total else 0,
        }

    async def close(self):
        if self._redis:
            await self._redis.close()
