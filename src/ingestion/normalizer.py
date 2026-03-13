"""
Event Normalizer
================
Converts raw binary/JSON frames from DMA or Snapshot feeds into NormalizedTick.

Pseudocode (Section 8a of assignment):

    function normalize(raw_frame, source):
        tick = parse_raw(raw_frame)           # decode exchange-specific binary
        tick.exchange_ts = to_epoch_ns(tick.exchange_ts)
        tick.recv_ts     = wall_clock_ns()
        tick.symbol      = canonical_symbol(tick.exchange_symbol)
        tick.dedup_key   = make_dedup_key(tick)
        return tick

Design decisions:
- Each exchange (NSE CM, NSE FO, BSE) has its own parser registered in PARSERS.
- Normalization is stateless → horizontally scalable workers.
- recv_ts is set as early as possible (in the feed reader, before queue hand-off)
  to measure ingestion latency accurately.
"""
from __future__ import annotations

import hashlib
import struct
import time
from typing import Callable, Dict, Optional

from src.common.models import (
    EventType, FeedSource, InstrumentType, LivenessTag, NormalizedTick
)

# ---------------------------------------------------------------------------
# Parser registry
# ---------------------------------------------------------------------------
RawParser = Callable[[bytes], dict]
_PARSERS: Dict[str, RawParser] = {}


def register_parser(exchange: str):
    """Decorator to register a raw-frame parser for an exchange."""
    def decorator(fn: RawParser) -> RawParser:
        _PARSERS[exchange] = fn
        return fn
    return decorator


# ---------------------------------------------------------------------------
# Example parsers (production would implement real NSE/BSE wire formats)
# ---------------------------------------------------------------------------
@register_parser("NSE_CM")
def _parse_nse_cm(raw: bytes) -> dict:
    """
    Parses NSE Capital Market tick (simplified; real format is NSE UDP multicast).
    Real NSE CM packet layout (abridged):
      Offset  Len  Field
      0       2    MessageType (0x01=Trade, 0x02=Quote)
      2       4    SequenceNo
      6       8    Timestamp (epoch microseconds)
      14      12   Symbol (right-padded spaces)
      26      4    Price * 100 (int32)
      30      4    Qty (int32)
      34      4    BidPrice * 100
      38      4    AskPrice * 100
      42      4    BidQty
      46      4    AskQty
    """
    if len(raw) < 50:
        raise ValueError(f"Packet too short: {len(raw)}")

    msg_type, seq, ts_us = struct.unpack_from(">HIQ", raw, 0)
    symbol = raw[14:26].decode("ascii").strip()
    price, qty, bid, ask, bid_q, ask_q = struct.unpack_from(">iiiiii", raw, 26)

    return {
        "msg_type": msg_type,
        "sequence_no": seq,
        "exchange_ts": ts_us * 1_000,   # μs → ns
        "exchange_symbol": symbol,
        "exchange": "NSE",
        "last_price": price / 100.0,
        "last_qty": qty,
        "bid_price": bid / 100.0,
        "ask_price": ask / 100.0,
        "bid_qty": bid_q,
        "ask_qty": ask_q,
    }


@register_parser("NSE_FO")
def _parse_nse_fo(raw: bytes) -> dict:
    """NSE Futures & Options — same layout, adds OI and option fields."""
    base = _parse_nse_cm(raw)
    if len(raw) >= 66:
        oi, strike_100, expiry_days = struct.unpack_from(">iii", raw, 50)
        base.update({
            "open_interest": oi,
            "strike": strike_100 / 100.0,
            "expiry_days": expiry_days,
        })
        opt_flag = raw[62:63].decode("ascii")
        base["option_type"] = opt_flag if opt_flag in ("C", "P") else None
    return base


# ---------------------------------------------------------------------------
# Symbol canonical mapping (exchange_symbol → platform symbol)
# ---------------------------------------------------------------------------
_SYMBOL_MAP: Dict[str, str] = {
    "RELIANCE": "RELIANCE",
    "NIFTY    ": "NIFTY50",
    "BANKNIFTY": "BANKNIFTY",
    # extend from instrument master at startup
}


def canonical_symbol(exchange_symbol: str) -> str:
    return _SYMBOL_MAP.get(exchange_symbol, exchange_symbol.strip())


# ---------------------------------------------------------------------------
# Dedup key
# ---------------------------------------------------------------------------
def make_dedup_key(symbol: str, exchange_ts: int, seq: int, source: FeedSource) -> str:
    """
    Collision-resistant dedup key.
    Uses symbol + exchange_ts + seq_no (not source) so that the same event
    arriving on both DMA and Snapshot feeds is correctly deduplicated.
    """
    raw = f"{symbol}:{exchange_ts}:{seq}"
    return hashlib.md5(raw.encode(), usedforsecurity=False).hexdigest()


# ---------------------------------------------------------------------------
# MSG_TYPE → EventType mapping
# ---------------------------------------------------------------------------
_MSG_TYPE_MAP: Dict[int, EventType] = {
    0x01: EventType.TRADE,
    0x02: EventType.QUOTE,
    0x03: EventType.DEPTH,
    0x04: EventType.INDEX,
    0x05: EventType.STATUS,
}


# ---------------------------------------------------------------------------
# Main normalize function
# ---------------------------------------------------------------------------
def normalize(raw: bytes, source: FeedSource, exchange: str) -> Optional[NormalizedTick]:
    """
    Normalize a raw exchange packet into a NormalizedTick.

    Pseudocode:
        1. Look up exchange parser
        2. Parse raw bytes → field dict
        3. Map fields to canonical names
        4. Compute dedup_key
        5. Return NormalizedTick (immutable dataclass)

    Returns None if the packet should be silently dropped (e.g. heartbeat).
    Raises ValueError on malformed packets (caller should log and skip).
    """
    parser = _PARSERS.get(exchange)
    if parser is None:
        raise ValueError(f"No parser registered for exchange: {exchange}")

    fields = parser(raw)

    msg_type = fields.get("msg_type", 0x01)
    event_type = _MSG_TYPE_MAP.get(msg_type)
    if event_type is None:
        return None   # heartbeat or unknown → drop

    recv_ts = time.time_ns()
    sym = canonical_symbol(fields["exchange_symbol"])
    exchange_ts = fields["exchange_ts"]
    seq = fields["sequence_no"]
    dedup_key = make_dedup_key(sym, exchange_ts, seq, source)

    # Detect instrument type from exchange + option fields
    if exchange == "NSE_FO":
        if fields.get("option_type"):
            itype = InstrumentType.OPT
        else:
            itype = InstrumentType.FUT
    else:
        itype = InstrumentType.EQ

    return NormalizedTick(
        symbol=sym,
        instrument_type=itype,
        exchange=fields.get("exchange", exchange),
        exchange_ts=exchange_ts,
        recv_ts=recv_ts,
        event_type=event_type,
        sequence_no=seq,
        source=source,
        last_price=fields.get("last_price"),
        last_qty=fields.get("last_qty"),
        bid_price=fields.get("bid_price"),
        ask_price=fields.get("ask_price"),
        bid_qty=fields.get("bid_qty"),
        ask_qty=fields.get("ask_qty"),
        open_interest=fields.get("open_interest"),
        volume=fields.get("volume"),
        strike=fields.get("strike"),
        expiry=fields.get("expiry"),
        option_type=fields.get("option_type"),
        dedup_key=dedup_key,
        tag=LivenessTag.LIVE,
    )
