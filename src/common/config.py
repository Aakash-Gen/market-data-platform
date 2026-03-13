"""
Central configuration loaded from environment variables.
"""
import os

# --- Kafka ---
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
KAFKA_TICK_TOPIC = "market.ticks.normalized"       # normalizer → consumers
KAFKA_RAW_DMA_TOPIC = "market.raw.dma"             # DMA feed → normalizer
KAFKA_RAW_SNAP_TOPIC = "market.raw.snapshot"       # snapshot feeds → normalizer
KAFKA_REPLAY_TOPIC = "market.replay"               # replay engine → normalizer (same path)
KAFKA_GAP_ALERTS_TOPIC = "market.gap.alerts"

# --- Redis ---
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
DEDUP_TTL_SECONDS = 60              # how long to keep dedup keys
RING_BUFFER_SIZE = 10_000           # ticks per symbol in ring buffer

# --- TimescaleDB ---
PG_DSN = os.getenv(
    "PG_DSN",
    "postgresql://mdp:mdp@localhost:5432/market_data"
)

# --- API ---
API_HOST = os.getenv("API_HOST", "0.0.0.0")
API_PORT = int(os.getenv("API_PORT", "8000"))

# --- WebSocket Publisher ---
WS_HOST = os.getenv("WS_HOST", "0.0.0.0")
WS_PORT = int(os.getenv("WS_PORT", "8001"))
WS_BACKPRESSURE_QUEUE = 2_000       # max pending messages per client before STALE marking
STALE_THRESHOLD_MS = 500            # ms behind live → mark STALE

# --- Replay ---
REPLAY_SPEEDS = {
    "1x": 1.0,
    "2x": 2.0,
    "10x": 10.0,
    "100x": 100.0,
    "burst": float("inf"),          # no throttle
}

# --- Sequence tracking ---
SEQ_GAP_ALERT_THRESHOLD = 1         # any gap > this triggers alert
SEQ_REORDER_WINDOW_MS = 50          # wait up to 50ms for out-of-order ticks

# --- Hot/Cold storage ---
HOT_DAYS = 7                        # keep last 7 days in hot TimescaleDB
COLD_STORAGE_PATH = os.getenv("COLD_STORAGE_PATH", "/data/cold")  # parquet files
