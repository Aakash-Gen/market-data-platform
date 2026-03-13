# Market Data Platform — Architecture Document

## 1. System Overview

A high-throughput market data platform for Indian equities and options capable of handling **10M+ ticks/day**.

### Architecture Diagram

```mermaid
flowchart TD
    subgraph EXCHANGE["Exchange Feeds (NSE/BSE)"]
        DMA["DMA UDP Multicast\n(Tick-by-Tick)"]
        SNAP_A["Snapshot Feed A\n(Redundant)"]
        SNAP_B["Snapshot Feed B\n(Redundant)"]
    end

    subgraph INGESTION["Ingestion Layer"]
        direction TB
        NRM["Normalizer\n(exchange binary → NormalizedTick)"]
        DEDUP["Deduplicator\n(Redis SETNX + LRU fallback)"]
        SEQ["SequenceTracker\n(gap detection + reorder buffer)"]
    end

    subgraph BUS["Message Bus"]
        KAFKA[("Kafka\nmarket.ticks.normalized\n(16 partitions, keyed by symbol)")]
    end

    subgraph STORAGE["Storage Layer"]
        TSDB[("TimescaleDB\nticks hypertable\n1-day chunks · 8 symbol partitions")]
        C1M["candles_1m\n(continuous aggregate)"]
        C5M["candles_5m\n(continuous aggregate)"]
        COLD["Cold Storage\n(Parquet / S3)\n> 90 days"]
    end

    subgraph REALTIME["Real-Time Layer"]
        RING["Ring Buffer\n(Redis LIST · 10K ticks/symbol)"]
        WSSRV["WebSocket Server :8001\nsubscribe · backfill · LIVE/STALE"]
        CLIENTS["WS Clients\n(multiple, per-symbol queues)"]
    end

    subgraph REPLAY["Replay Engine"]
        RE["ReplayEngine\n(reads DB or Parquet)"]
        HEAP["HeapScheduler\n(min-heap merge · N symbols)"]
    end

    subgraph API["Historical API :8000"]
        FASTAPI["FastAPI\n/ticks · /candles · /instruments · /replay"]
    end

    DMA -->|raw UDP packets| NRM
    SNAP_A -->|raw UDP packets| NRM
    SNAP_B -->|raw UDP packets| NRM

    NRM --> DEDUP
    DEDUP --> SEQ
    SEQ -->|NormalizedTick| KAFKA

    KAFKA -->|consumer: tick-writer| TSDB
    KAFKA -->|consumer: ws-publisher| RING
    KAFKA -->|consumer: ws-publisher| WSSRV

    TSDB --> C1M
    TSDB --> C5M
    TSDB -.->|compress > 7d · export > 90d| COLD

    RING -->|backfill on connect| WSSRV
    WSSRV --> CLIENTS

    RE --> HEAP
    HEAP -->|source=REPLAY → same Kafka topic| KAFKA
    COLD -->|Parquet read| RE
    TSDB -->|hot data cursor| RE

    TSDB --> FASTAPI
    C1M --> FASTAPI
    C5M --> FASTAPI
    RE --> FASTAPI

    style EXCHANGE fill:#f0f4ff,stroke:#4a6fa5
    style INGESTION fill:#fff4e6,stroke:#e07b00
    style BUS fill:#e6ffe6,stroke:#2e7d32
    style STORAGE fill:#fce4ec,stroke:#c62828
    style REALTIME fill:#e8f5e9,stroke:#388e3c
    style REPLAY fill:#f3e5f5,stroke:#7b1fa2
    style API fill:#e3f2fd,stroke:#1565c0
```

### Text Diagram (fallback)

```
                         ┌──────────────────────────────────────────────────────────┐
                         │                   INGESTION LAYER                        │
                         │                                                          │
  NSE CM UDP ──────────► │  DMAFeedReader ──┐                                       │
  NSE FO UDP ──────────► │  DMAFeedReader ──┤                                       │
                         │                  ├─► Normalizer ─► Deduplicator          │
  Snapshot A ──────────► │  SnapshotReader ─┤         │           │                 │
  Snapshot B ──────────► │  SnapshotReader ─┘         │      SequenceTracker        │
                         │                            │           │                 │
                         └────────────────────────────┼───────────┼─────────────────┘
                                                       ▼           ▼
                                              ┌─────────────────────────┐
                                              │  Kafka: market.ticks    │
                                              │     .normalized         │
                                              └──────┬──────────────────┘
                                                     │
                          ┌──────────────────────────┼──────────────────────────┐
                          │                          │                          │
                          ▼                          ▼                          ▼
               ┌──────────────────┐      ┌──────────────────┐      ┌──────────────────┐
               │   Tick Store     │      │  WS Publisher    │      │  Replay Engine   │
               │  (TimescaleDB)   │      │   + Ring Buffer  │      │  (reads DB,      │
               │                 │      │   (Redis)        │      │  re-injects to   │
               │  candles_1m MV  │      │                  │      │  same Kafka)     │
               │  candles_5m MV  │      │                  │      └──────────────────┘
               └──────┬───────────┘      └────────┬─────────┘
                      │                           │
                      ▼                           ▼
           ┌─────────────────────┐     ┌────────────────────┐
           │  Historical API     │     │   WebSocket        │
           │  FastAPI :8000      │     │   Server :8001     │
           └─────────────────────┘     └────────────────────┘
```

---

## 2. Component Descriptions

### 2.1 DMA Feed Reader (`src/ingestion/dma_feed.py`)
- Opens non-blocking UDP multicast socket per exchange (NSE CM, NSE FO)
- Receives packets via `asyncio` loop + executor
- Socket receive buffer set to 16MB to absorb tick bursts
- On disconnection: exponential backoff reconnect (1s → 30s max)
- On reconnect: `SequenceTracker.reset_feed()` called → fresh state

### 2.2 Snapshot Feed Reader
- Same as DMA but reads from different multicast groups
- Two replicas (Snap-A, Snap-B) run in parallel with DMA
- Same Deduplicator catches duplicates across all 3 sources
- Automatically fills gaps when DMA has missing sequences

### 2.3 Normalizer (`src/ingestion/normalizer.py`)
- Stateless, horizontally scalable
- Exchange-specific binary parsers registered via decorator
- Outputs canonical `NormalizedTick` (exchange-agnostic)
- `recv_ts` stamped at byte arrival (before queue hand-off)
- `dedup_key = md5(symbol:exchange_ts:seq_no)` — source-independent

### 2.4 Deduplicator (`src/ingestion/deduplicator.py`)
- Redis `SETNX` with 60s TTL → atomic, distributed
- Catches same tick from DMA + 2 snapshot feeds
- Fallback: in-process LRU (200K entries) when Redis down

### 2.5 Sequence Tracker (`src/ingestion/sequence_tracker.py`)
- Per `(source, exchange)` state: expected_seq, reorder_buf
- 50ms reorder window before declaring a gap
- Gap alert published to Kafka `market.gap.alerts`
- On gap: skip missing seqs, log error, increment counter

### 2.6 Kafka (`market.ticks.normalized`)
- Partitioned by symbol (hash) → same symbol always same partition
- Consumers: TickStore, WebSocket Publisher, Ring Buffer Writer
- Replay Engine also writes here → uniform downstream processing

### 2.7 Tick Store (`src/storage/tick_store.py`)
- Async asyncpg connection pool (5–50 connections)
- Batched COPY (up to 500 ticks per batch, flush every 100ms)
- TimescaleDB hypertables: 1-day chunks, 8 space partitions by symbol
- Continuous aggregates: candles_1m, candles_5m (pre-computed)

### 2.8 Ring Buffer (`src/publisher/ring_buffer.py`)
- In-memory `deque(maxlen=10000)` per symbol (L1 cache)
- Redis-backed list for cross-replica sharing
- Used for WebSocket backfill from T0 (market open) to T (connect time)

### 2.9 WebSocket Publisher (`src/publisher/websocket_server.py`)
- Per-client bounded `asyncio.Queue` (2000 items)
- Backpressure: if queue >50% full → STALE tag; if full → drop oldest
- On subscribe: backfill from ring buffer, then live stream
- Scales horizontally (multiple replicas behind load balancer)

### 2.10 Replay Engine (`src/replay/replay_engine.py`)
- Reads from TimescaleDB (hot) or Parquet (cold)
- HeapScheduler merges N symbol streams → global exchange_ts order
- Publishes to `market.ticks.normalized` with `source=REPLAY`
- Speed: 1x / 2x / 10x / 100x / burst
- Dynamic speed change via `HeapScheduler.set_speed()`

### 2.11 Historical API (`src/api/server.py`)
- FastAPI, async
- `/ticks` — raw tick query (max 1-day range, 100K limit)
- `/candles` — from materialized views (fast)
- `/instruments` — pg_trgm fuzzy search
- `/replay` — start/stop/status replay jobs

---

## 3. Data Model

### NormalizedTick (canonical internal event)
```
symbol          TEXT         e.g. "RELIANCE"
instrument_type ENUM         EQ | FUT | OPT | IDX
exchange        TEXT         NSE | BSE | NFO
exchange_ts     INT64        epoch nanoseconds (exchange clock)
recv_ts         INT64        epoch nanoseconds (ingestion wall clock)
event_type      ENUM         TRADE | QUOTE | DEPTH | INDEX | STATUS
sequence_no     INT64        feed sequence number
source          ENUM         DMA | SNAP_A | SNAP_B | REPLAY
last_price      FLOAT64
last_qty        INT32
bid_price       FLOAT64
ask_price       FLOAT64
bid_qty         INT32
ask_qty         INT32
open_interest   INT64
volume          INT64
total_traded_value  FLOAT64
strike          FLOAT64      (options)
expiry          DATE         ISO format (options)
option_type     TEXT         CE | PE (options)
tag             ENUM         LIVE | STALE
dedup_key       TEXT         md5(symbol:exchange_ts:seq)
```

### TimescaleDB ticks table
- Hypertable on `exchange_ts`, 1-day chunks
- Space partition on `symbol` (8 partitions)
- Primary index: `(symbol, exchange_ts DESC)`
- Compression after 7 days, retention 2 years

### Hot / Cold storage
```
0–7 days    → TimescaleDB (NVMe, uncompressed, fastest queries)
7–90 days   → TimescaleDB compressed (columnar, 10x smaller)
90+ days    → Parquet on S3/NFS, queried via DuckDB or Spark
```

---

## 4. WebSocket Protocol

```
// Subscribe
Client → {"action":"subscribe","symbols":["RELIANCE","NIFTY50"]}

// Backfill start
Server → {"type":"backfill_start","symbol":"RELIANCE","count":3200}

// Tick event
Server → {
  "type":"tick", "symbol":"RELIANCE", "exchange":"NSE",
  "exchange_ts":1710300000000000000, "event_type":"TRADE",
  "last_price":2850.50, "last_qty":100,
  "bid_price":2850.40, "ask_price":2850.60,
  "tag":"LIVE"
}

// Backfill end → live ticks now flowing
Server → {"type":"backfill_end","symbol":"RELIANCE"}

// Ping/pong keepalive
Client → {"action":"ping"}
Server → {"type":"pong"}
```

---

## 5. Replay Design

### Flow
```
DB/Parquet ──► HeapScheduler ──► Kafka(normalized) ──► [TickStore, Publisher, ...]
                    │
                    └── same path as live DMA (transparent to downstream)
```

### HeapScheduler Algorithm
```python
# Prime: push first tick from each symbol
for symbol, iterator in iterators.items():
    first = next(iterator)
    heappush(heap, (first.exchange_ts, counter, symbol, first, iterator))

# Replay loop
t_data_start = heap[0].exchange_ts
t_wall_start = now()

while heap:
    (ts, _, symbol, tick, it) = heappop(heap)

    # Pace to wall clock
    data_elapsed_ns = ts - t_data_start
    wall_target = t_wall_start + data_elapsed_ns / speed
    sleep(max(0, wall_target - now()))

    emit(tick)          # publish to Kafka

    next_tick = next(it, None)
    if next_tick:
        heappush(heap, (next_tick.exchange_ts, counter, symbol, next_tick, it))
```

### Speed modes
| Speed | Behavior |
|-------|----------|
| 1x | Real-time — 6.5hr trading day takes 6.5hr |
| 2x | Twice as fast |
| 10x | 6.5hr day in 39 minutes |
| 100x | 6.5hr day in ~4 minutes |
| burst | No throttle — DB/Kafka bound (~100K ticks/s) |

---

## 6. Failure Handling

### Feed Disconnection
1. `DMAFeedReader` catches socket exception
2. `SequenceTracker.reset_feed()` — clears expected_seq
3. Reconnect with exponential backoff (1s → 30s)
4. Meanwhile Snapshot feeds continue → no data loss
5. On DMA reconnect, sequence gaps auto-filled from Snapshots via dedup

### Kafka Unavailable
- Ingestion: local in-memory queue (bounded 50K ticks) buffers while reconnecting
- On reconnect: drain buffer to Kafka
- If queue full: tick drop with metric increment (acceptable — snapshots provide redundancy)

### Redis Unavailable (Dedup/RingBuffer)
- Deduplicator: falls back to in-process LRU (some cross-replica dupes possible)
- RingBuffer: L1 in-memory cache continues working (backfill limited to single replica)

### TimescaleDB Unavailable
- TickStore buffers batches in memory; retries after reconnect
- API server returns 503 with `Retry-After` header
- WebSocket publisher continues operating (ring buffer unaffected)

### WebSocket Client Slow/Dead
- Bounded send queue (2000 items)
- Ticks marked STALE when queue >50% full
- On queue full: oldest items dropped, client continues (degraded quality)
- Dead connections detected by WebSocket ping/pong timeout (10s)

---

## 7. Trade-offs Discussion

### Why TimescaleDB over InfluxDB/ClickHouse?
- Native PostgreSQL — same SQL, existing tooling, JOIN with instrument master
- Continuous aggregates are first-class (no external job)
- asyncpg is mature and fast (binary protocol, connection pool)
- InfluxDB: no SQL JOINs, separate ecosystem
- ClickHouse: excellent for analytics but more ops complexity, no native async Python

### Why Kafka over direct DB writes?
- Decouples ingestion from storage — feed reader never blocks on DB
- Multiple consumers (store + publisher + candle builder) from single topic
- Replay uses identical path as live → no special-case code downstream
- Trade-off: extra hop adds ~1–5ms latency

### Why Ring Buffer for backfill vs DB query on connect?
- DB query on every client connect at market open = thundering herd
- Ring buffer in Redis: O(1) read, no DB load
- Trade-off: ring buffer only covers last 10K ticks (~few minutes); older backfill still needs DB

### Why asyncio over threading/multiprocessing?
- Feed reading is I/O-bound → asyncio ideal
- Single-threaded → no lock contention for subscription maps
- Multiple feed readers run as concurrent coroutines in one process
- Trade-off: CPU-bound normalization needs executor (or separate process)

### Why COPY over INSERT for batch writes?
- PostgreSQL COPY: ~100K rows/s vs ~10K rows/s for bulk INSERT
- No per-row parsing overhead
- Trade-off: COPY fails atomically (all or nothing) — mitigated by retry logic

### Dedup key excludes source feed
- `md5(symbol:exchange_ts:seq)` without source
- Same tick from DMA + Snapshot-A + Snapshot-B → single output
- Trade-off: two genuinely different events with same (symbol, ts, seq) would be wrongly deduped — mitigated by exchange_ts nanosecond precision + seq

---

## 8. Scale & Reliability

### 10M+ ticks/day capacity
- 10M ticks/6.5hr = ~427 ticks/sec average
- Peak: ~5x average = ~2100 ticks/sec
- Single COPY batch of 500 ticks every 100ms = 5K ticks/sec write capacity
- TimescaleDB: tested to 100K+ inserts/sec

### Horizontal scaling
- **Ingestion**: one process per exchange (NSE_CM, NSE_FO, BSE) — can't share a multicast socket
- **Kafka**: add partitions + consumers to scale tick processing
- **TickStore**: add writer replicas consuming different Kafka partitions
- **WebSocket**: N replicas behind TCP load balancer; ring buffer shared via Redis
- **API**: stateless FastAPI — scale with gunicorn/uvicorn workers

### Partitioning
- TimescaleDB: 1-day time chunks + 8 symbol space partitions
- Kafka: partition by symbol hash → ordered per symbol, parallel across symbols
- WebSocket: clients distributed across replicas by LB round-robin
