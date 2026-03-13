"""
Historical API Server (Section 4)
====================================
FastAPI server exposing:
  GET  /ticks            — fetch ticks by symbol + time range
  GET  /candles          — fetch OHLCV candles (1m or 5m)
  GET  /instruments      — instrument search (fuzzy)
  GET  /instruments/{symbol}  — instrument detail
  POST /replay           — start a replay job
  GET  /replay/{job_id}  — replay job status
  DELETE /replay/{job_id} — cancel replay
  GET  /health           — health check
  GET  /stats            — component stats

API contracts (Section 9d):
────────────────────────────
GET /ticks?symbol=RELIANCE&exchange=NSE&from_ts=1710214200000000000&to_ts=1710234000000000000
  → 200 { ticks: [...], count: N, truncated: bool }

GET /candles?symbol=RELIANCE&exchange=NSE&from_ts=...&to_ts=...&resolution=60
  → 200 { candles: [...], resolution: 60, count: N }

GET /instruments?q=RELIAN&exchange=NSE&limit=10
  → 200 { instruments: [...] }

POST /replay  body: { trade_date, symbols, speed, exchange }
  → 202 { job_id, status }

Error responses:
  400 { error: "...", detail: "..." }
  404 { error: "not_found" }
  429 { error: "rate_limited" }
  500 { error: "internal", detail: "..." }
"""
from __future__ import annotations

import datetime
import logging
from typing import List, Optional

from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from src.replay.replay_engine import ReplayEngine
from src.storage.tick_store import TickStore

log = logging.getLogger(__name__)

app = FastAPI(
    title="Market Data Platform API",
    version="1.0.0",
    description="Historical tick data, candles, and replay for Indian equities & options",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# Singletons (initialized on startup)
tick_store: Optional[TickStore] = None
replay_engine: Optional[ReplayEngine] = None


@app.on_event("startup")
async def startup():
    global tick_store, replay_engine
    tick_store = TickStore()
    await tick_store.connect()
    replay_engine = ReplayEngine()
    await replay_engine.connect()
    log.info("API server started")


@app.on_event("shutdown")
async def shutdown():
    if tick_store:
        await tick_store.close()
    if replay_engine:
        await replay_engine.close()


# ---------------------------------------------------------------------------
# Ticks endpoint
# ---------------------------------------------------------------------------
@app.get("/ticks")
async def get_ticks(
    symbol: str = Query(..., description="Symbol e.g. RELIANCE"),
    exchange: str = Query("NSE", description="Exchange: NSE | BSE | NFO"),
    from_ts: int = Query(..., description="Start epoch nanoseconds"),
    to_ts: int = Query(..., description="End epoch nanoseconds"),
    event_type: Optional[str] = Query(None, description="TRADE | QUOTE | DEPTH"),
    limit: int = Query(10_000, ge=1, le=100_000),
):
    """
    Fetch raw ticks for a symbol in a time range.

    Time range is bounded to 1 trading day max to prevent runaway queries.
    Use limit parameter to paginate.
    """
    _validate_time_range(from_ts, to_ts, max_span_ns=24 * 3600 * 1_000_000_000)

    ticks = await tick_store.fetch_ticks(
        symbol=symbol.upper(),
        exchange=exchange.upper(),
        from_ts=from_ts,
        to_ts=to_ts,
        event_type=event_type,
        limit=limit + 1,   # fetch +1 to detect truncation
    )

    truncated = len(ticks) > limit
    if truncated:
        ticks = ticks[:limit]

    return {
        "symbol": symbol.upper(),
        "exchange": exchange.upper(),
        "from_ts": from_ts,
        "to_ts": to_ts,
        "count": len(ticks),
        "truncated": truncated,
        "ticks": ticks,
    }


# ---------------------------------------------------------------------------
# Candles endpoint
# ---------------------------------------------------------------------------
@app.get("/candles")
async def get_candles(
    symbol: str = Query(...),
    exchange: str = Query("NSE"),
    from_ts: int = Query(..., description="Start epoch nanoseconds"),
    to_ts: int = Query(..., description="End epoch nanoseconds"),
    resolution: int = Query(60, description="Candle width in seconds: 60 or 300"),
):
    """
    Fetch OHLCV candles aggregated from tick data.
    resolution=60  → 1-minute candles
    resolution=300 → 5-minute candles

    Served from TimescaleDB continuous aggregate views (pre-computed, fast).
    """
    if resolution not in (60, 300):
        raise HTTPException(400, detail="resolution must be 60 (1m) or 300 (5m)")

    _validate_time_range(from_ts, to_ts, max_span_ns=90 * 24 * 3600 * 1_000_000_000)

    candles = await tick_store.fetch_candles(
        symbol=symbol.upper(),
        exchange=exchange.upper(),
        from_ts=from_ts,
        to_ts=to_ts,
        resolution=resolution,
    )

    return {
        "symbol": symbol.upper(),
        "exchange": exchange.upper(),
        "resolution": resolution,
        "resolution_label": "1m" if resolution == 60 else "5m",
        "count": len(candles),
        "candles": [
            {
                "open_ts": c.open_ts,
                "close_ts": c.close_ts,
                "open": c.open,
                "high": c.high,
                "low": c.low,
                "close": c.close,
                "volume": c.volume,
                "oi": c.oi,
                "tick_count": c.tick_count,
            }
            for c in candles
        ],
    }


# ---------------------------------------------------------------------------
# Instrument search
# ---------------------------------------------------------------------------
@app.get("/instruments")
async def search_instruments(
    q: str = Query(..., min_length=2, description="Symbol prefix or fuzzy search"),
    exchange: Optional[str] = Query(None),
    limit: int = Query(20, ge=1, le=100),
):
    """
    Fuzzy instrument search using PostgreSQL trigram similarity.
    Supports partial matches: 'RELIAN' → RELIANCE, 'NIFTY' → NIFTY50/BANKNIFTY.
    """
    results = await tick_store.search_instruments(
        query=q.upper(), exchange=exchange, limit=limit
    )
    return {"query": q, "count": len(results), "instruments": results}


@app.get("/instruments/{symbol}")
async def get_instrument(symbol: str, exchange: str = Query("NSE")):
    results = await tick_store.search_instruments(
        query=symbol.upper(), exchange=exchange, limit=1
    )
    if not results:
        raise HTTPException(404, detail=f"Instrument {symbol} not found")
    return results[0]


# ---------------------------------------------------------------------------
# Replay endpoints
# ---------------------------------------------------------------------------
class ReplayRequest(BaseModel):
    trade_date: datetime.date = Field(..., description="Date to replay e.g. 2025-03-10")
    symbols: Optional[List[str]] = Field(None, description="Symbols to replay (None = all)")
    speed: str = Field("1x", description="1x | 2x | 10x | 100x | burst")
    exchange: str = Field("NSE")
    job_id: Optional[str] = Field(None, description="Custom job ID")


@app.post("/replay", status_code=202)
async def start_replay(req: ReplayRequest):
    """
    Start a historical replay job.
    Returns immediately with job_id; replay runs in background.
    Ticks are published to the same Kafka topic as live data.
    """
    try:
        job = await replay_engine.start_replay(
            trade_date=req.trade_date,
            symbols=[s.upper() for s in req.symbols] if req.symbols else None,
            speed=req.speed,
            exchange=req.exchange.upper(),
            job_id=req.job_id,
        )
        return {"job_id": job.job_id, "status": job.status()}
    except ValueError as e:
        raise HTTPException(400, detail=str(e))


@app.get("/replay/{job_id}")
async def get_replay_status(job_id: str):
    job = replay_engine._active_jobs.get(job_id)
    if not job:
        raise HTTPException(404, detail=f"Replay job {job_id} not found")
    return job.status()


@app.delete("/replay/{job_id}", status_code=204)
async def cancel_replay(job_id: str):
    await replay_engine.stop_replay(job_id)


# ---------------------------------------------------------------------------
# Health & stats
# ---------------------------------------------------------------------------
@app.get("/health")
async def health():
    return {"status": "ok", "version": "1.0.0"}


@app.get("/stats")
async def stats():
    return {
        "tick_store": tick_store.stats() if tick_store else {},
        "active_replays": len(replay_engine._active_jobs) if replay_engine else 0,
    }


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def _validate_time_range(from_ts: int, to_ts: int, max_span_ns: int):
    if from_ts >= to_ts:
        raise HTTPException(400, detail="from_ts must be less than to_ts")
    if to_ts - from_ts > max_span_ns:
        raise HTTPException(
            400,
            detail=f"Time range too large. Max: {max_span_ns // 1_000_000_000}s",
        )
