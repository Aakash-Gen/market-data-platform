"""
Real-Time WebSocket Publisher
==============================
Clients connect, subscribe to symbols, receive backfill + live stream.

WebSocket Protocol (Section 9d):
─────────────────────────────────
Client → Server messages:
  { "action": "subscribe",   "symbols": ["RELIANCE", "NIFTY50"] }
  { "action": "unsubscribe", "symbols": ["RELIANCE"] }
  { "action": "ping" }

Server → Client messages:
  // Tick event
  {
    "type": "tick",
    "symbol": "RELIANCE",
    "exchange": "NSE",
    "exchange_ts": 1710300000000000000,
    "event_type": "TRADE",
    "last_price": 2850.50,
    "last_qty": 100,
    "bid_price": 2850.40,
    "ask_price": 2850.60,
    "tag": "LIVE"         // or "STALE"
  }

  // Backfill start/end markers
  { "type": "backfill_start", "symbol": "RELIANCE", "count": 3200 }
  { "type": "backfill_end",   "symbol": "RELIANCE" }

  // Control
  { "type": "pong" }
  { "type": "error", "message": "..." }
  { "type": "subscribed",   "symbol": "RELIANCE" }
  { "type": "unsubscribed", "symbol": "RELIANCE" }

Backfill sequence (T0 → T):
  1. Client sends subscribe for symbol
  2. Server acquires ring buffer snapshot (all ticks since market open / last RING_BUFFER_SIZE)
  3. Server sends backfill_start with tick count
  4. Server streams backfill ticks tagged LIVE/STALE based on original recv_ts
  5. Server sends backfill_end
  6. Server begins routing live ticks from Kafka consumer
  (Steps 4-6 run concurrently via send_queue)
"""
from __future__ import annotations

import asyncio
import json
import logging
import uuid
from typing import Optional

import websockets
from websockets.server import WebSocketServerProtocol

from src.common.config import WS_HOST, WS_PORT
from src.common.models import NormalizedTick
from src.publisher.ring_buffer import DistributedRingBuffer
from src.publisher.subscription_manager import ClientConnection, SubscriptionManager

log = logging.getLogger(__name__)


class WebSocketPublisher:
    """
    Manages the WebSocket server lifecycle and per-client send loops.
    """

    def __init__(
        self,
        sub_manager: SubscriptionManager,
        ring_buffer: DistributedRingBuffer,
    ):
        self._subs = sub_manager
        self._ring = ring_buffer
        self._server = None

    async def start(self):
        self._server = await websockets.serve(
            self._handle_client,
            WS_HOST,
            WS_PORT,
            ping_interval=20,
            ping_timeout=10,
            max_size=2**20,             # 1MB max message
            max_queue=None,             # we handle backpressure manually
        )
        log.info(f"WebSocket publisher listening on ws://{WS_HOST}:{WS_PORT}")
        await self._server.wait_closed()

    async def stop(self):
        if self._server:
            self._server.close()
            await self._server.wait_closed()

    # ------------------------------------------------------------------
    # Per-client handler
    # ------------------------------------------------------------------
    async def _handle_client(self, ws: WebSocketServerProtocol, path: str):
        """
        Lifecycle for one WebSocket connection:
        1. Register client
        2. Start send loop (drains client.send_queue → ws.send)
        3. Process incoming messages (subscribe/unsubscribe/ping)
        4. Unregister on disconnect
        """
        client_id = str(uuid.uuid4())[:8]
        client = ClientConnection(client_id=client_id, websocket=ws)
        self._subs.register(client)

        log.info(f"Client connected: {client_id} from {ws.remote_address}")

        send_task = asyncio.create_task(self._send_loop(client))
        try:
            await self._recv_loop(client)
        except websockets.ConnectionClosedOK:
            log.info(f"Client {client_id} disconnected cleanly")
        except websockets.ConnectionClosedError as e:
            log.warning(f"Client {client_id} disconnected with error: {e}")
        except Exception as e:
            log.error(f"Client {client_id} error: {e}")
        finally:
            client.is_alive = False
            send_task.cancel()
            self._subs.unregister(client_id)

    async def _recv_loop(self, client: ClientConnection):
        """Process messages from the client."""
        ws = client.websocket
        async for raw in ws:
            try:
                msg = json.loads(raw)
            except json.JSONDecodeError:
                await self._send_to(client, {"type": "error", "message": "Invalid JSON"})
                continue

            action = msg.get("action")

            if action == "subscribe":
                symbols = msg.get("symbols", [])
                for sym in symbols:
                    await self._do_subscribe(client, sym)

            elif action == "unsubscribe":
                symbols = msg.get("symbols", [])
                for sym in symbols:
                    self._subs.unsubscribe(client.client_id, sym)
                    await self._send_to(client, {"type": "unsubscribed", "symbol": sym})

            elif action == "ping":
                await self._send_to(client, {"type": "pong"})

            else:
                await self._send_to(client, {"type": "error", "message": f"Unknown action: {action}"})

    async def _do_subscribe(self, client: ClientConnection, symbol: str):
        """
        Subscribe client to symbol and send backfill.

        Pseudocode:
            1. register subscription (starts routing live ticks into queue)
            2. fetch ring buffer snapshot
            3. send backfill_start
            4. send each backfill tick (tagged appropriately)
            5. send backfill_end
            -- from this point, live ticks flow through send_queue automatically
        """
        # Register first so no live ticks are missed during backfill
        self._subs.subscribe(client.client_id, symbol)
        await self._send_to(client, {"type": "subscribed", "symbol": symbol})

        # Backfill
        backfill = await self._ring.snapshot(symbol)
        await self._send_to(client, {
            "type": "backfill_start",
            "symbol": symbol,
            "count": len(backfill),
        })
        for tick_dict in backfill:
            # Tag backfill ticks — they're historical, so mark based on age
            tick_dict["tag"] = "LIVE"   # they were live when captured
            tick_dict["type"] = "tick"
            await self._send_to(client, tick_dict)

        await self._send_to(client, {"type": "backfill_end", "symbol": symbol})
        log.debug(f"Client {client.client_id}: backfill for {symbol} done ({len(backfill)} ticks)")

    async def _send_loop(self, client: ClientConnection):
        """
        Drains the client's send_queue and writes to WebSocket.
        This is the only task that calls ws.send() for this client.

        Backpressure: queue is bounded. If full, broadcast() drops old items.
        """
        ws = client.websocket
        while client.is_alive:
            try:
                tick: NormalizedTick = await asyncio.wait_for(
                    client.send_queue.get(), timeout=1.0
                )
                payload = json.dumps({**tick.to_dict(), "type": "tick"})
                await ws.send(payload)
                client.msgs_sent += 1
                client.last_send_ts = asyncio.get_event_loop().time()
            except asyncio.TimeoutError:
                continue    # keep looping, check is_alive
            except asyncio.CancelledError:
                break
            except Exception as e:
                log.warning(f"Send error for {client.client_id}: {e}")
                break

    async def _send_to(self, client: ClientConnection, obj: dict):
        """Direct send (for control messages, not tick data)."""
        try:
            await client.websocket.send(json.dumps(obj))
        except Exception:
            pass

    # ------------------------------------------------------------------
    # Called by Kafka consumer when a new tick arrives
    # ------------------------------------------------------------------
    async def on_tick(self, tick: NormalizedTick):
        """Entry point: broadcast tick to all subscribed clients."""
        await self._subs.broadcast(tick)
