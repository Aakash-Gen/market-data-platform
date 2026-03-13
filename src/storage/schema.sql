-- =============================================================================
-- Market Data Platform — TimescaleDB Schema
-- =============================================================================
-- Design decisions:
--   • TimescaleDB hypertables for time-series ticks (automatic chunk mgmt)
--   • Partitioned by (symbol, exchange) via chunk_time_interval = 1 day
--   • Hot data: last 7 days in TimescaleDB (NVMe SSDs)
--   • Cold data: older chunks compressed in TimescaleDB or exported as Parquet
--   • Continuous aggregates for 1m and 5m candles (no query-time aggregation)
--   • BRIN index on time + B-tree on symbol for time-range queries
-- =============================================================================

-- ---------------------------------------------------------------------------
-- Extensions
-- ---------------------------------------------------------------------------
CREATE EXTENSION IF NOT EXISTS timescaledb;
CREATE EXTENSION IF NOT EXISTS pg_trgm;        -- for instrument fuzzy search

-- ---------------------------------------------------------------------------
-- Instrument Master
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS instruments (
    symbol          TEXT        NOT NULL,
    isin            TEXT,
    instrument_type TEXT        NOT NULL,       -- EQ | FUT | OPT | IDX
    exchange        TEXT        NOT NULL,
    lot_size        INT         NOT NULL DEFAULT 1,
    tick_size       NUMERIC     NOT NULL DEFAULT 0.05,
    strike          NUMERIC,
    expiry          DATE,
    option_type     CHAR(2),                    -- CE | PE
    underlying      TEXT,
    is_active       BOOLEAN     NOT NULL DEFAULT TRUE,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (symbol, exchange)
);

-- Full-text + trigram search for instrument search endpoint
CREATE INDEX IF NOT EXISTS idx_instruments_symbol_trgm
    ON instruments USING gin (symbol gin_trgm_ops);
CREATE INDEX IF NOT EXISTS idx_instruments_isin ON instruments(isin);
CREATE INDEX IF NOT EXISTS idx_instruments_underlying ON instruments(underlying)
    WHERE underlying IS NOT NULL;

-- ---------------------------------------------------------------------------
-- Ticks (main hypertable)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ticks (
    -- time is always first column for TimescaleDB hypertable
    exchange_ts     TIMESTAMPTZ NOT NULL,       -- exchange-assigned timestamp
    recv_ts         TIMESTAMPTZ NOT NULL,       -- our ingest timestamp

    symbol          TEXT        NOT NULL,
    exchange        TEXT        NOT NULL,
    instrument_type TEXT        NOT NULL,
    event_type      TEXT        NOT NULL,       -- TRADE | QUOTE | DEPTH | INDEX

    sequence_no     BIGINT      NOT NULL,
    source          TEXT        NOT NULL,       -- DMA | SNAP_A | SNAP_B | REPLAY
    dedup_key       TEXT        NOT NULL,

    -- price / size
    last_price      NUMERIC,
    last_qty        INT,
    bid_price       NUMERIC,
    ask_price       NUMERIC,
    bid_qty         INT,
    ask_qty         INT,
    open_interest   BIGINT,
    volume          BIGINT,
    total_traded_value NUMERIC,

    -- options-specific
    strike          NUMERIC,
    expiry          DATE,
    option_type     CHAR(2)
);

-- Convert to hypertable: 1-day chunks, partitioned by time
SELECT create_hypertable(
    'ticks', 'exchange_ts',
    chunk_time_interval => INTERVAL '1 day',
    if_not_exists => TRUE
);

-- Space partitioning by symbol hash (8 partitions) for parallelism
SELECT add_dimension('ticks', 'symbol', number_partitions => 8, if_not_exists => TRUE);

-- ---------------------------------------------------------------------------
-- Indexes on ticks
-- ---------------------------------------------------------------------------
-- Primary query pattern: WHERE symbol = ? AND exchange_ts BETWEEN ? AND ?
CREATE INDEX IF NOT EXISTS idx_ticks_sym_ts
    ON ticks (symbol, exchange_ts DESC);

-- Exchange + time (for full-market replay)
CREATE INDEX IF NOT EXISTS idx_ticks_exch_ts
    ON ticks (exchange, exchange_ts DESC);

-- Dedup key lookup index (dedup enforced at app layer via Redis, this is for tracing only)
CREATE INDEX IF NOT EXISTS idx_ticks_dedup
    ON ticks (dedup_key);

-- ---------------------------------------------------------------------------
-- Compression policy: compress chunks older than 7 days
-- ---------------------------------------------------------------------------
ALTER TABLE ticks SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'symbol,exchange',
    timescaledb.compress_orderby   = 'exchange_ts DESC'
);

SELECT add_compression_policy('ticks', INTERVAL '7 days', if_not_exists => TRUE);

-- Retention: drop chunks older than 2 years (cold data exported to Parquet before this)
SELECT add_retention_policy('ticks', INTERVAL '2 years', if_not_exists => TRUE);

-- ---------------------------------------------------------------------------
-- Continuous Aggregate — 1-minute candles
-- ---------------------------------------------------------------------------
CREATE MATERIALIZED VIEW IF NOT EXISTS candles_1m
WITH (timescaledb.continuous) AS
SELECT
    time_bucket('1 minute', exchange_ts) AS bucket,
    symbol,
    exchange,
    first(last_price, exchange_ts)  AS open,
    max(last_price)                 AS high,
    min(last_price)                 AS low,
    last(last_price, exchange_ts)   AS close,
    sum(last_qty)                   AS volume,
    last(open_interest, exchange_ts) AS oi,
    count(*)                        AS tick_count
FROM ticks
WHERE event_type = 'TRADE'
GROUP BY bucket, symbol, exchange
WITH NO DATA;

-- Refresh policy: update every 1 minute, end_offset must be >= bucket size (1 min)
SELECT add_continuous_aggregate_policy(
    'candles_1m',
    start_offset => INTERVAL '10 minutes',
    end_offset   => INTERVAL '1 minute',
    schedule_interval => INTERVAL '1 minute',
    if_not_exists => TRUE
);

-- ---------------------------------------------------------------------------
-- Continuous Aggregate — 5-minute candles
-- ---------------------------------------------------------------------------
CREATE MATERIALIZED VIEW IF NOT EXISTS candles_5m
WITH (timescaledb.continuous) AS
SELECT
    time_bucket('5 minutes', bucket) AS bucket,
    symbol,
    exchange,
    first(open, bucket)     AS open,
    max(high)               AS high,
    min(low)                AS low,
    last(close, bucket)     AS close,
    sum(volume)             AS volume,
    last(oi, bucket)        AS oi,
    sum(tick_count)         AS tick_count
FROM candles_1m
GROUP BY time_bucket('5 minutes', bucket), symbol, exchange
WITH NO DATA;

SELECT add_continuous_aggregate_policy(
    'candles_5m',
    start_offset => INTERVAL '30 minutes',
    end_offset   => INTERVAL '5 minutes',
    schedule_interval => INTERVAL '5 minutes',
    if_not_exists => TRUE
);

-- Indexes on candle views
CREATE INDEX IF NOT EXISTS idx_candles_1m_sym_bucket
    ON candles_1m (symbol, bucket DESC);
CREATE INDEX IF NOT EXISTS idx_candles_5m_sym_bucket
    ON candles_5m (symbol, bucket DESC);

-- ---------------------------------------------------------------------------
-- Replay metadata (which days have been archived)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS replay_days (
    trade_date      DATE        NOT NULL,
    exchange        TEXT        NOT NULL,
    tick_count      BIGINT      NOT NULL DEFAULT 0,
    size_bytes      BIGINT,
    status          TEXT        NOT NULL DEFAULT 'pending',  -- pending|ready|error
    cold_path       TEXT,                    -- path to parquet if cold
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (trade_date, exchange)
);

-- ---------------------------------------------------------------------------
-- Gap alert log
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS gap_alerts (
    id              BIGSERIAL   PRIMARY KEY,
    alerted_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    source          TEXT        NOT NULL,
    exchange        TEXT        NOT NULL,
    from_seq        BIGINT      NOT NULL,
    to_seq          BIGINT      NOT NULL,
    gap_size        BIGINT      GENERATED ALWAYS AS (to_seq - from_seq) STORED,
    resolved        BOOLEAN     NOT NULL DEFAULT FALSE
);
