"""Sliding-window anomaly detector with percentile math and alert hysteresis."""

from __future__ import annotations

import math
import time
from dataclasses import dataclass, field

from src.models import IncidentEvent, LogEvent, ServiceSnapshot


def nearest_rank_percentile(sorted_values: list[float], percentile: float) -> float:
    """Compute exact nearest-rank percentile on a pre-sorted non-empty list."""
    if not sorted_values:
        return 0.0
    if percentile <= 0:
        return round(sorted_values[0], 2)
    if percentile >= 100:
        return round(sorted_values[-1], 2)
    rank = math.ceil((percentile / 100.0) * len(sorted_values))
    index = max(0, min(len(sorted_values) - 1, rank - 1))
    return round(sorted_values[index], 2)


@dataclass(slots=True)
class SecondBucket:
    """Aggregated telemetry for a single 1-second slot in the circular window."""

    epoch_sec: int = -1
    total: int = 0
    errors: int = 0
    latencies: list[float] = field(default_factory=list)

    def reset(self, epoch_sec: int) -> None:
        self.epoch_sec = epoch_sec
        self.total = 0
        self.errors = 0
        self.latencies.clear()


@dataclass
class _ServiceState:
    """Per-service circular bucket ring and hysteresis state machine."""

    buckets: list[SecondBucket]
    state: str = "NORMAL"  # "NORMAL" or "ALERTING"
    consecutive_breaches: int = 0
    consecutive_healthy: int = 0
    active_metric_type: str = ""


class SlidingWindowDetector:
    """Computes rolling error rates & p95/p99 latencies over a 60s window.

    Uses a fixed-size circular array of 1-second buckets per service and applies
    hysteresis (N consecutive breaches to open, M consecutive healthy ticks to
    resolve) to eliminate alert flapping on single transient blips.
    """

    def __init__(
        self,
        window_seconds: int = 60,
        error_rate_threshold: float = 0.05,
        p95_threshold_ms: float = 500.0,
        trigger_consecutive: int = 3,
        resolve_consecutive: int = 5,
        min_samples_for_alert: int = 10,
    ) -> None:
        self._window_seconds = window_seconds
        self._error_threshold = error_rate_threshold
        self._p95_threshold = p95_threshold_ms
        self._trigger_consecutive = trigger_consecutive
        self._resolve_consecutive = resolve_consecutive
        self._min_samples = min_samples_for_alert
        self._services: dict[str, _ServiceState] = {}

    def _get_or_create_service(self, service_name: str) -> _ServiceState:
        svc = self._services.get(service_name)
        if svc is None:
            svc = _ServiceState(
                buckets=[SecondBucket() for _ in range(self._window_seconds)]
            )
            self._services[service_name] = svc
        return svc

    def record(self, event: LogEvent) -> None:
        """Record a single LogEvent into its 1-second circular bucket."""
        svc = self._get_or_create_service(event.service_name)
        sec = int(event.timestamp)
        slot = sec % self._window_seconds
        bucket = svc.buckets[slot]

        if bucket.epoch_sec != sec:
            bucket.reset(sec)

        bucket.total += 1
        if event.is_error:
            bucket.errors += 1
        bucket.latencies.append(event.latency_ms)

    def snapshot_service(
        self,
        service_name: str,
        now: float | None = None,
    ) -> ServiceSnapshot:
        """Compute current rolling metrics for `service_name` without mutating state."""
        current_sec = int(now if now is not None else time.time())
        cutoff_sec = current_sec - self._window_seconds + 1
        svc = self._get_or_create_service(service_name)

        total = 0
        errors = 0
        latencies: list[float] = []

        for bucket in svc.buckets:
            if bucket.epoch_sec >= cutoff_sec and bucket.epoch_sec <= current_sec:
                total += bucket.total
                errors += bucket.errors
                latencies.extend(bucket.latencies)

        latencies.sort()
        error_rate = (errors / total) if total > 0 else 0.0
        rps = total / float(self._window_seconds)

        return ServiceSnapshot(
            service_name=service_name,
            window_seconds=self._window_seconds,
            total_requests=total,
            error_count=errors,
            error_rate=round(error_rate, 4),
            rps=round(rps, 2),
            p50_ms=nearest_rank_percentile(latencies, 50),
            p95_ms=nearest_rank_percentile(latencies, 95),
            p99_ms=nearest_rank_percentile(latencies, 99),
            state=svc.state,
            consecutive_breaches=svc.consecutive_breaches,
            consecutive_healthy=svc.consecutive_healthy,
        )

    def evaluate_all(
        self,
        now: float | None = None,
    ) -> tuple[list[ServiceSnapshot], list[IncidentEvent]]:
        """Evaluate every active service and emit any incident transitions."""
        eval_time = now if now is not None else time.time()
        snapshots: list[ServiceSnapshot] = []
        incidents: list[IncidentEvent] = []

        for name in sorted(self._services.keys()):
            svc = self._services[name]
            snap = self.snapshot_service(name, now=eval_time)

            if snap.total_requests < self._min_samples:
                snapshots.append(snap)
                continue

            error_breach = snap.error_rate > self._error_threshold
            latency_breach = snap.p95_ms > self._p95_threshold
            is_breaching = error_breach or latency_breach

            if is_breaching:
                svc.consecutive_breaches += 1
                svc.consecutive_healthy = 0

                if (
                    svc.state == "NORMAL"
                    and svc.consecutive_breaches >= self._trigger_consecutive
                ):
                    svc.state = "ALERTING"
                    if error_breach:
                        metric_type = "ERROR_RATE"
                        observed = round(snap.error_rate * 100.0, 2)
                        threshold = round(self._error_threshold * 100.0, 2)
                        summary = (
                            f"{name} sustained error rate {observed}% "
                            f"(threshold {threshold}%)"
                        )
                    else:
                        metric_type = "P95_LATENCY"
                        observed = snap.p95_ms
                        threshold = self._p95_threshold
                        summary = (
                            f"{name} sustained p95 latency {observed}ms "
                            f"(threshold {threshold}ms)"
                        )

                    svc.active_metric_type = metric_type
                    incidents.append(
                        IncidentEvent(
                            service_name=name,
                            action="OPEN",
                            metric_type=metric_type,
                            observed_value=observed,
                            threshold_value=threshold,
                            timestamp=eval_time,
                            summary=summary,
                        )
                    )
            else:
                svc.consecutive_healthy += 1
                svc.consecutive_breaches = 0

                if (
                    svc.state == "ALERTING"
                    and svc.consecutive_healthy >= self._resolve_consecutive
                ):
                    svc.state = "NORMAL"
                    metric_type = svc.active_metric_type or "RECOVERY"
                    observed = (
                        round(snap.error_rate * 100.0, 2)
                        if metric_type == "ERROR_RATE"
                        else snap.p95_ms
                    )
                    threshold = (
                        round(self._error_threshold * 100.0, 2)
                        if metric_type == "ERROR_RATE"
                        else self._p95_threshold
                    )
                    incidents.append(
                        IncidentEvent(
                            service_name=name,
                            action="RESOLVE",
                            metric_type=metric_type,
                            observed_value=observed,
                            threshold_value=threshold,
                            timestamp=eval_time,
                            summary=f"{name} recovered for {self._resolve_consecutive} consecutive checks",
                        )
                    )

            # Refresh state fields on snapshot after transition
            snap.state = svc.state
            snap.consecutive_breaches = svc.consecutive_breaches
            snap.consecutive_healthy = svc.consecutive_healthy
            snapshots.append(snap)

        return snapshots, incidents
