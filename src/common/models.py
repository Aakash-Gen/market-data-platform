"""
Core data models for the Market Data Platform.
All internal components communicate using NormalizedTick.
"""
from __future__ import annotations

import time
from dataclasses import dataclass, field
from enum import Enum
from typing import Optional


class EventType(str, Enum):
    TRADE = "TRADE"
    QUOTE = "QUOTE"       # best bid/ask
    DEPTH = "DEPTH"       # full order book depth
    INDEX = "INDEX"
    STATUS = "STATUS"     # market open/close/halt


class FeedSource(str, Enum):
    DMA = "DMA"             # tick-by-tick direct market access
    SNAPSHOT_A = "SNAP_A"   # snapshot feed replica A
    SNAPSHOT_B = "SNAP_B"   # snapshot feed replica B
    REPLAY = "REPLAY"       # historical replay (same path as DMA)


class LivenessTag(str, Enum):
    LIVE = "LIVE"
    STALE = "STALE"


class InstrumentType(str, Enum):
    EQ = "EQ"       # equity
    FUT = "FUT"     # futures
    OPT = "OPT"     # options
    IDX = "IDX"     # index


@dataclass(frozen=True, slots=True)
class NormalizedTick:
    """
    Canonical event that flows through every internal component.
    Produced by the Normalizer, consumed by: TickStore, Publisher, Replay.
    """
    # --- identity ---
    symbol: str                     # e.g. "RELIANCE", "NIFTY50"
    instrument_type: InstrumentType
    exchange: str                   # NSE | BSE | NFO | MCX

    # --- timing ---
    exchange_ts: int                # exchange-assigned epoch nanoseconds
    recv_ts: int                    # wall-clock ns at ingestion (set by normalizer)

    # --- event content ---
    event_type: EventType
    sequence_no: int                # feed sequence number (for gap detection)
    source: FeedSource

    # --- price/size (None when not applicable for event type) ---
    last_price: Optional[float] = None
    last_qty: Optional[int] = None
    bid_price: Optional[float] = None
    ask_price: Optional[float] = None
    bid_qty: Optional[int] = None
    ask_qty: Optional[int] = None
    open_interest: Optional[int] = None
    volume: Optional[int] = None
    total_traded_value: Optional[float] = None

    # --- options-specific ---
    strike: Optional[float] = None
    expiry: Optional[str] = None    # ISO date "2025-03-27"
    option_type: Optional[str] = None  # CE | PE

    # --- liveness (set by publisher) ---
    tag: LivenessTag = LivenessTag.LIVE

    # --- dedup key (computed externally, stored for tracing) ---
    dedup_key: str = ""

    def to_dict(self) -> dict:
        return {
            "symbol": self.symbol,
            "instrument_type": self.instrument_type.value,
            "exchange": self.exchange,
            "exchange_ts": self.exchange_ts,
            "recv_ts": self.recv_ts,
            "event_type": self.event_type.value,
            "sequence_no": self.sequence_no,
            "source": self.source.value,
            "last_price": self.last_price,
            "last_qty": self.last_qty,
            "bid_price": self.bid_price,
            "ask_price": self.ask_price,
            "bid_qty": self.bid_qty,
            "ask_qty": self.ask_qty,
            "open_interest": self.open_interest,
            "volume": self.volume,
            "total_traded_value": self.total_traded_value,
            "strike": self.strike,
            "expiry": self.expiry,
            "option_type": self.option_type,
            "tag": self.tag.value,
        }


@dataclass
class Instrument:
    """Static instrument master record."""
    symbol: str
    isin: str
    instrument_type: InstrumentType
    exchange: str
    lot_size: int = 1
    tick_size: float = 0.05
    strike: Optional[float] = None
    expiry: Optional[str] = None
    option_type: Optional[str] = None
    underlying: Optional[str] = None
    is_active: bool = True


@dataclass
class Candle:
    """OHLCV candle for a given resolution."""
    symbol: str
    exchange: str
    resolution_sec: int     # 60 = 1m, 300 = 5m
    open_ts: int            # epoch ns of candle open
    close_ts: int
    open: float
    high: float
    low: float
    close: float
    volume: int
    oi: Optional[int] = None
    tick_count: int = 0
