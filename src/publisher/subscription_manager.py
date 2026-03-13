"""
Subscription Manager
=====================
Tracks which WebSocket clients are subscribed to which symbols.
Thread-safe for asyncio.

Data structure:
    subscriptions: dict[symbol → set[ClientConnection]]
    client_symbols: dict[client_id → set[symbol]]

Backpressure: if a client's send queue exceeds WS_BACKPRESSURE_QUEUE,
  mark ticks as STALE and drain (don't block the broadcast loop).
"""
from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass, field
from typing import Dict, Optional, Set

from src.common.config import STALE_THRESHOLD_MS, WS_BACKPRESSURE_QUEUE
from src.common.models import LivenessTag, NormalizedTick

log = logging.getLogger(__name__)


@dataclass
class ClientConnection:
    client_id: str
    websocket: object                   # websockets.WebSocketServerProtocol
    subscribed_symbols: Set[str] = field(default_factory=set)
    send_queue: asyncio.Queue = field(default_factory=lambda: asyncio.Queue(maxsize=WS_BACKPRESSURE_QUEUE))
    connected_at: float = field(default_factory=time.monotonic)
    last_send_ts: float = field(default_factory=time.monotonic)
    msgs_sent: int = 0
    msgs_dropped: int = 0
    is_alive: bool = True


class SubscriptionManager:
    """
    Manages symbol → set[client] mappings.
    Provides broadcast() which fans out a tick to all subscribed clients.
    """

    def __init__(self):
        # symbol → set of client_ids
        self._subs: Dict[str, Set[str]] = {}
        # client_id → ClientConnection
        self._clients: Dict[str, ClientConnection] = {}

    def register(self, client: ClientConnection):
        self._clients[client.client_id] = client
        log.info(f"Client registered: {client.client_id}")

    def unregister(self, client_id: str):
        client = self._clients.pop(client_id, None)
        if client:
            for sym in client.subscribed_symbols:
                self._subs.get(sym, set()).discard(client_id)
        log.info(f"Client unregistered: {client_id}")

    def subscribe(self, client_id: str, symbol: str):
        client = self._clients.get(client_id)
        if not client:
            return
        client.subscribed_symbols.add(symbol)
        if symbol not in self._subs:
            self._subs[symbol] = set()
        self._subs[symbol].add(client_id)
        log.debug(f"Client {client_id} subscribed to {symbol}")

    def unsubscribe(self, client_id: str, symbol: str):
        client = self._clients.get(client_id)
        if client:
            client.subscribed_symbols.discard(symbol)
        if symbol in self._subs:
            self._subs[symbol].discard(client_id)

    async def broadcast(self, tick: NormalizedTick):
        """
        Fan out a tick to all clients subscribed to tick.symbol.

        Backpressure handling:
          If a client's send_queue is full:
            → mark tick as STALE
            → drop the oldest item if queue still full
            → this prevents a slow client from blocking others
        """
        client_ids = self._subs.get(tick.symbol, set()).copy()
        if not client_ids:
            return

        for cid in client_ids:
            client = self._clients.get(cid)
            if not client or not client.is_alive:
                continue

            # Determine liveness tag based on queue depth and lag
            tag = self._liveness_tag(client, tick)
            if tag == LivenessTag.STALE:
                import dataclasses
                tick = dataclasses.replace(tick, tag=LivenessTag.STALE)

            try:
                client.send_queue.put_nowait(tick)
            except asyncio.QueueFull:
                # Queue full → drop oldest (non-blocking)
                try:
                    client.send_queue.get_nowait()
                    client.msgs_dropped += 1
                except asyncio.QueueEmpty:
                    pass
                try:
                    client.send_queue.put_nowait(tick)
                except asyncio.QueueFull:
                    client.msgs_dropped += 1

    def _liveness_tag(self, client: ClientConnection, tick: NormalizedTick) -> LivenessTag:
        """
        Mark STALE if:
          1. Client queue is more than 50% full (lagging), OR
          2. tick.recv_ts is more than STALE_THRESHOLD_MS behind wall clock
        """
        queue_pct = client.send_queue.qsize() / WS_BACKPRESSURE_QUEUE
        if queue_pct > 0.5:
            return LivenessTag.STALE

        now_ms = time.time() * 1000
        recv_ms = tick.recv_ts / 1_000_000
        lag_ms = now_ms - recv_ms
        if lag_ms > STALE_THRESHOLD_MS:
            return LivenessTag.STALE

        return LivenessTag.LIVE

    def client_count(self) -> int:
        return len(self._clients)

    def subscription_count(self, symbol: str) -> int:
        return len(self._subs.get(symbol, set()))

    def stats(self) -> dict:
        return {
            "clients": self.client_count(),
            "symbols": len(self._subs),
            "client_details": {
                cid: {
                    "symbols": list(c.subscribed_symbols),
                    "queue_depth": c.send_queue.qsize(),
                    "msgs_sent": c.msgs_sent,
                    "msgs_dropped": c.msgs_dropped,
                }
                for cid, c in self._clients.items()
            },
        }
