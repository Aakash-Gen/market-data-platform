# Market Data Platform — Indian Equities & Options

A production-grade market data platform for NSE/BSE equities and options.
Handles **10M+ ticks/day** with real-time WebSocket streaming, historical API, and replay.

## Architecture

```
NSE DMA UDP  ──► Normalizer ──► Deduplicator ──► SequenceTracker
NSE Snap A   ──►              (Redis SETNX)     (gap detection)
NSE Snap B   ──►                    │
                                    ▼
                          Kafka: market.ticks.normalized
                                    │
                    ┌───────────────┼───────────────┐
                    ▼               ▼               ▼
              TimescaleDB     Ring Buffer       Replay Engine
              (tick store)    (Redis, 10K)      (heap scheduler)
              candles_1m MV                         │
              candles_5m MV                         └──► same Kafka topic
                    │
              FastAPI :8000      WebSocket :8001
```

## Quick Start

```bash
# Start all services
docker compose up -d

# Wait for health checks, then run tests
pip install -r requirements.txt
pytest tests/ -v
```

## Services

| Service | Port | Description |
|---------|------|-------------|
| Historical API | 8000 | REST API for ticks, candles, instruments |
| WebSocket Publisher | 8001 | Real-time tick streaming |
| TimescaleDB | 5432 | Tick storage + candle materialized views |
| Kafka | 9092 | Internal event bus |
| Redis | 6379 | Dedup cache + ring buffer |

## API Endpoints

### Historical Ticks
```
GET /ticks?symbol=RELIANCE&exchange=NSE&from_ts=<ns>&to_ts=<ns>&limit=10000
```

### OHLCV Candles
```
GET /candles?symbol=RELIANCE&exchange=NSE&from_ts=<ns>&to_ts=<ns>&resolution=60
GET /candles?symbol=RELIANCE&exchange=NSE&from_ts=<ns>&to_ts=<ns>&resolution=300
```

### Instrument Search
```
GET /instruments?q=RELIAN&exchange=NSE
GET /instruments/RELIANCE?exchange=NSE
```

### Replay
```
POST /replay
{
  "trade_date": "2025-03-10",
  "symbols": ["RELIANCE", "NIFTY50"],
  "speed": "10x",
  "exchange": "NSE"
}

GET  /replay/{job_id}
DELETE /replay/{job_id}
```

## WebSocket Protocol

Connect to `ws://localhost:8001`

```json
// Subscribe
{"action": "subscribe", "symbols": ["RELIANCE", "NIFTY50"]}

// Receive backfill then live stream
{"type": "backfill_start", "symbol": "RELIANCE", "count": 3200}
{"type": "tick", "symbol": "RELIANCE", "last_price": 2850.5, "tag": "LIVE", ...}
{"type": "backfill_end", "symbol": "RELIANCE"}
```

## Project Structure

```
market-data-platform/
├── src/
│   ├── common/
│   │   ├── models.py          # NormalizedTick, Candle, Instrument dataclasses
│   │   └── config.py          # Environment-based configuration
│   ├── ingestion/
│   │   ├── normalizer.py      # Exchange binary → NormalizedTick
│   │   ├── deduplicator.py    # Redis SETNX dedup + LRU fallback
│   │   ├── sequence_tracker.py # Gap detection + reorder buffer
│   │   ├── dma_feed.py        # DMA + Snapshot feed readers
│   │   └── main.py            # Ingestion service entry point
│   ├── storage/
│   │   ├── schema.sql         # TimescaleDB hypertables + continuous aggregates
│   │   └── tick_store.py      # Async COPY writer + query reader
│   ├── publisher/
│   │   ├── ring_buffer.py     # Circular buffer for backfill (Redis + in-memory)
│   │   ├── subscription_manager.py  # Client subscriptions + backpressure
│   │   ├── websocket_server.py      # WebSocket server + backfill logic
│   │   └── main.py            # Publisher service entry point
│   ├── replay/
│   │   ├── heap_scheduler.py  # Min-heap multi-symbol ordered replay
│   │   └── replay_engine.py   # DB → HeapScheduler → Kafka
│   └── api/
│       └── server.py          # FastAPI historical API
├── docs/
│   └── ARCHITECTURE.md        # Full architecture doc with trade-offs
├── tests/
│   └── test_core.py           # Unit tests: normalizer, dedup, seq, ring, heap
├── docker-compose.yml
├── Dockerfile
└── requirements.txt
```

## Key Design Decisions

| Decision | Choice | Reason |
|----------|--------|--------|
| Time-series DB | TimescaleDB | PostgreSQL-native, continuous aggregates, asyncpg |
| Message bus | Kafka | Fan-out to multiple consumers, replay uses same path |
| Dedup | Redis SETNX + TTL | Atomic, distributed, auto-eviction |
| Backfill | Redis ring buffer | No DB load on client connect |
| Replay ordering | Min-heap | O(T log N) merge of N symbol streams |
| WebSocket backpressure | Bounded asyncio.Queue | Slow client → STALE tag, then drop |
| Candle aggregation | Continuous aggregates | Pre-computed, query at any time |
| Hot/cold storage | TimescaleDB compress + Parquet | 7-day hot, compressed to 90d, Parquet beyond |
