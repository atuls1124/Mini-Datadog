"""Configuration settings for the ingestion engine, buffer, and anomaly detector."""

from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class EngineConfig:
    """Runtime configuration loaded from environment variables with safe defaults."""

    host: str = os.getenv("ENGINE_HOST", "0.0.0.0")
    tcp_port: int = int(os.getenv("TCP_PORT", "9000"))
    udp_port: int = int(os.getenv("UDP_PORT", "9001"))
    http_port: int = int(os.getenv("HTTP_PORT", "8000"))

    # Backpressure & batching
    ring_buffer_capacity: int = int(os.getenv("RING_BUFFER_CAPACITY", "10000"))
    backpressure_policy: str = os.getenv("BACKPRESSURE_POLICY", "drop_oldest")
    batch_size: int = int(os.getenv("BATCH_SIZE", "500"))
    flush_interval_sec: float = float(os.getenv("FLUSH_INTERVAL_SEC", "0.5"))
    worker_count: int = int(os.getenv("WORKER_COUNT", "2"))
    max_line_bytes: int = int(os.getenv("MAX_LINE_BYTES", "65536"))

    # Sliding-window anomaly detection
    window_seconds: int = int(os.getenv("WINDOW_SECONDS", "60"))
    error_rate_threshold: float = float(os.getenv("ERROR_RATE_THRESHOLD", "0.05"))
    p95_latency_threshold_ms: float = float(os.getenv("P95_THRESHOLD_MS", "500.0"))
    trigger_consecutive_windows: int = int(os.getenv("TRIGGER_CONSECUTIVE", "3"))
    resolve_consecutive_windows: int = int(os.getenv("RESOLVE_CONSECUTIVE", "5"))
    min_samples_for_alert: int = int(os.getenv("MIN_SAMPLES_FOR_ALERT", "10"))

    # Storage
    db_path: str = os.getenv("SQLITE_DB_PATH", "mini_datadog.db")
