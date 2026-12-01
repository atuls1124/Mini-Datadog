-- PostgreSQL Time-Series Schema for Mini-Datadog
-- Optimized for append-heavy log ingestion and fast rolling-window queries.

CREATE TABLE IF NOT EXISTS raw_logs (
    id BIGSERIAL,
    service_name VARCHAR(64) NOT NULL,
    level VARCHAR(16) NOT NULL,
    latency_ms DOUBLE PRECISION NOT NULL,
    status_code INTEGER NOT NULL,
    protocol VARCHAR(8) NOT NULL,
    message VARCHAR(512) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (id, created_at)
);

-- BRIN index uses ~1% of B-Tree space for append-only time-series timestamps
CREATE INDEX IF NOT EXISTS idx_raw_logs_created_brin
    ON raw_logs USING BRIN (created_at);

-- Composite B-Tree index for per-service log tailing
CREATE INDEX IF NOT EXISTS idx_raw_logs_service_time
    ON raw_logs (service_name, created_at DESC);

CREATE TABLE IF NOT EXISTS metric_snapshots (
    id BIGSERIAL PRIMARY KEY,
    service_name VARCHAR(64) NOT NULL,
    bucket_time TIMESTAMPTZ NOT NULL,
    total_requests INTEGER NOT NULL,
    error_count INTEGER NOT NULL,
    error_rate DOUBLE PRECISION NOT NULL,
    rps DOUBLE PRECISION NOT NULL,
    p50_ms DOUBLE PRECISION NOT NULL,
    p95_ms DOUBLE PRECISION NOT NULL,
    p99_ms DOUBLE PRECISION NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_metrics_service_bucket
    ON metric_snapshots (service_name, bucket_time DESC);

CREATE TABLE IF NOT EXISTS incidents (
    id BIGSERIAL PRIMARY KEY,
    service_name VARCHAR(64) NOT NULL,
    metric_type VARCHAR(32) NOT NULL,
    status VARCHAR(16) NOT NULL,
    observed_value DOUBLE PRECISION NOT NULL,
    threshold_value DOUBLE PRECISION NOT NULL,
    summary TEXT NOT NULL,
    opened_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    resolved_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_incidents_status_opened
    ON incidents (status, opened_at DESC);
