"""Domain models for log ingestion, metrics aggregation, and incident tracking."""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Literal

LogLevel = Literal["DEBUG", "INFO", "WARN", "ERROR", "CRITICAL"]


@dataclass(slots=True)
class LogEvent:
    """Normalized log packet ingested from TCP or UDP listeners."""

    service_name: str
    level: str
    latency_ms: float
    status_code: int
    message: str
    protocol: str = "TCP"
    timestamp: float = field(default_factory=time.time)

    @property
    def is_error(self) -> bool:
        """Return True if the event represents a server/application error."""
        return self.status_code >= 500 or self.level in ("ERROR", "CRITICAL")


@dataclass(slots=True)
class ServiceSnapshot:
    """Rolling 60-second telemetry snapshot for a single service."""

    service_name: str
    window_seconds: int
    total_requests: int
    error_count: int
    error_rate: float
    rps: float
    p50_ms: float
    p95_ms: float
    p99_ms: float
    state: str  # "NORMAL" or "ALERTING"
    consecutive_breaches: int
    consecutive_healthy: int


@dataclass(slots=True)
class IncidentEvent:
    """State transition emitted when a service enters or exits ALERTING state."""

    service_name: str
    action: Literal["OPEN", "RESOLVE"]
    metric_type: str
    observed_value: float
    threshold_value: float
    timestamp: float
    summary: str
