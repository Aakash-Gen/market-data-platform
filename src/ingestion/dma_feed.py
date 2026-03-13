"""
DMA (Tick-by-Tick) Feed Reader
================================
Connects to the exchange multicast UDP stream, reads raw packets,
normalizes them, deduplicates, sequence-checks, and publishes
to the internal Kafka topic.

Failover logic:
  - Primary DMA socket fails → switch to Snapshot feed A
  - Snapshot A fails → switch to Snapshot B
  - On reconnect, sequence tracker resets and Snapshot fills the gap
    until DMA sequence catches up (gap heal).

Architecture:
  DMA UDP socket ──► FeedReader ──► Normalizer ──► Deduplicator
                                                         │
                                               SequenceTracker
                                                         │
                                               Kafka producer ──► market.ticks.normalized
"""
from __future__ import annotations

import asyncio
import logging
import socket
import time
from typing import Optional

from aiokafka import AIOKafkaProducer
import json

from src.common.config import KAFKA_BOOTSTRAP, KAFKA_TICK_TOPIC
from src.common.models import FeedSource, NormalizedTick
from src.ingestion.deduplicator import Deduplicator
from src.ingestion.normalizer import normalize
from src.ingestion.sequence_tracker import SequenceTracker

log = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Feed configuration (one entry per multicast group)
# ---------------------------------------------------------------------------
FEED_CONFIGS = {
    "NSE_CM": {
        "mcast_group": "239.1.1.1",
        "mcast_port": 5001,
        "interface": "eth0",
    },
    "NSE_FO": {
        "mcast_group": "239.1.1.2",
        "mcast_port": 5002,
        "interface": "eth0",
    },
}

MAX_PACKET_SIZE = 1500       # bytes (Ethernet MTU)
RECONNECT_DELAY = 1.0        # seconds between reconnect attempts
MAX_RECONNECT_DELAY = 30.0


class DMAFeedReader:
    """
    Reads raw UDP multicast packets from an exchange DMA feed.

    Responsibilities:
    1. Open multicast UDP socket
    2. Read packets in tight loop (recv buffer → normalize → dedup → seq check → publish)
    3. Detect disconnection and reconnect with exponential backoff
    4. Publish health metrics (packets/s, drop rate, lag)
    """

    def __init__(
        self,
        exchange: str,
        deduplicator: Deduplicator,
        seq_tracker: SequenceTracker,
        producer: AIOKafkaProducer,
        source: FeedSource = FeedSource.DMA,
    ):
        self.exchange = exchange
        self.source = source
        self._dedup = deduplicator
        self._seq = seq_tracker
        self._producer = producer
        self._running = False
        self._stats = {
            "packets_recv": 0,
            "ticks_published": 0,
            "ticks_duped": 0,
            "errors": 0,
        }
        cfg = FEED_CONFIGS.get(exchange, {})
        self._mcast_group = cfg.get("mcast_group", "239.0.0.1")
        self._mcast_port = cfg.get("mcast_port", 5000)

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------
    async def run(self):
        """Main loop: connect → read → reconnect on failure."""
        self._running = True
        delay = RECONNECT_DELAY

        while self._running:
            try:
                await self._connect_and_read()
                delay = RECONNECT_DELAY   # reset on clean exit
            except asyncio.CancelledError:
                break
            except Exception as e:
                self._stats["errors"] += 1
                log.error(f"[{self.exchange}] Feed error: {e}. Reconnecting in {delay}s")
                self._seq.reset_feed(self.source, self.exchange)
                await asyncio.sleep(delay)
                delay = min(delay * 2, MAX_RECONNECT_DELAY)

        log.info(f"[{self.exchange}] DMA feed stopped")

    def stop(self):
        self._running = False

    def stats(self) -> dict:
        return {**self._stats, "exchange": self.exchange, "source": self.source}

    # ------------------------------------------------------------------
    # Internal
    # ------------------------------------------------------------------
    async def _connect_and_read(self):
        """
        Open a non-blocking multicast UDP socket and read in a loop.

        Pseudocode for feed read loop:
            sock = open_multicast_udp(group, port)
            while running:
                raw = sock.recv(MAX_PACKET_SIZE)       # non-blocking via asyncio
                recv_ts = time_ns()
                tick = normalize(raw, source, exchange)
                if tick is None: continue              # heartbeat
                if await dedup.is_duplicate(tick): continue
                async for ordered_tick in seq_tracker.process(tick):
                    await publish(ordered_tick)
        """
        loop = asyncio.get_running_loop()
        sock = self._open_multicast_socket()
        log.info(f"[{self.exchange}] Connected to DMA feed {self._mcast_group}:{self._mcast_port}")

        try:
            while self._running:
                # Non-blocking recv via asyncio executor
                raw = await loop.run_in_executor(None, sock.recv, MAX_PACKET_SIZE)
                self._stats["packets_recv"] += 1

                try:
                    tick = normalize(raw, self.source, self.exchange)
                except ValueError as e:
                    log.debug(f"[{self.exchange}] Malformed packet: {e}")
                    continue

                if tick is None:
                    continue   # heartbeat or unknown msg type

                # Deduplication
                if await self._dedup.is_duplicate(tick):
                    self._stats["ticks_duped"] += 1
                    continue

                # Sequence ordering
                async for ordered in self._seq.process(tick):
                    await self._publish(ordered)

        finally:
            sock.close()

    def _open_multicast_socket(self) -> socket.socket:
        """
        Open a UDP multicast receive socket.
        Production would also set SO_RCVBUF to a large value (e.g. 16MB)
        to absorb burst ticks without kernel drops.
        """
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 16 * 1024 * 1024)  # 16MB recv buf
        sock.bind(("", self._mcast_port))

        import struct
        mreq = struct.pack("4sL", socket.inet_aton(self._mcast_group), socket.INADDR_ANY)
        sock.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP, mreq)
        sock.setblocking(False)
        return sock

    async def _publish(self, tick: NormalizedTick):
        """Publish a normalized tick to Kafka."""
        value = json.dumps(tick.to_dict()).encode()
        await self._producer.send(
            KAFKA_TICK_TOPIC,
            key=tick.symbol.encode(),    # partition by symbol
            value=value,
        )
        self._stats["ticks_published"] += 1


# ---------------------------------------------------------------------------
# Snapshot feed (redundant failover) — same interface, different source tag
# ---------------------------------------------------------------------------
class SnapshotFeedReader(DMAFeedReader):
    """
    Snapshot feeds (A and B) read from separate multicast groups.
    They produce the same NormalizedTick format as DMA.
    Deduplication ensures that if DMA + Snapshot both emit the same tick,
    only the first arrival is forwarded downstream.

    Failover strategy:
    - DMA is primary. Snapshot A and B run in parallel.
    - If DMA has a gap (seq_tracker alerts), Snapshot fills via the same pipeline.
    - This is transparent downstream because dedup_key ignores source.
    """

    def __init__(self, exchange: str, feed_id: str, **kwargs):
        source = FeedSource.SNAPSHOT_A if feed_id == "A" else FeedSource.SNAPSHOT_B
        super().__init__(exchange=exchange, source=source, **kwargs)
        self.feed_id = feed_id
        # Snapshot feeds have different multicast addresses
        snap_configs = {
            "NSE_CM_A": ("239.2.1.1", 5101),
            "NSE_CM_B": ("239.2.1.2", 5102),
            "NSE_FO_A": ("239.2.2.1", 5201),
            "NSE_FO_B": ("239.2.2.2", 5202),
        }
        key = f"{exchange}_{feed_id}"
        self._mcast_group, self._mcast_port = snap_configs.get(key, ("239.2.0.1", 5100))
