"""Unit tests for sliding-window percentiles, eviction, and alert hysteresis."""

from src.anomaly import SlidingWindowDetector, nearest_rank_percentile
from src.models import LogEvent


def test_nearest_rank_percentile_accuracy():
    vals = [float(i) for i in range(1, 101)]
    assert nearest_rank_percentile(vals, 50) == 50.0
    assert nearest_rank_percentile(vals, 95) == 95.0
    assert nearest_rank_percentile(vals, 99) == 99.0
    assert nearest_rank_percentile([], 95) == 0.0


def test_hysteresis_ignores_single_blip_and_alerts_on_sustained_spike():
    detector = SlidingWindowDetector(
        window_seconds=60,
        error_rate_threshold=0.10,
        p95_threshold_ms=500.0,
        trigger_consecutive=3,
        resolve_consecutive=2,
        min_samples_for_alert=5,
    )
    t0 = 1_700_000_000.0

    # Inject 10 high-error events
    for i in range(10):
        detector.record(
            LogEvent(
                service_name="checkout",
                level="ERROR",
                latency_ms=800.0,
                status_code=500,
                message="db timeout",
                timestamp=t0 + (i % 2),
            )
        )

    # First 2 checks breach, should NOT trigger ALERTING yet
    snaps1, inc1 = detector.evaluate_all(now=t0 + 1)
    assert snaps1[0].state == "NORMAL"
    assert inc1 == []

    snaps2, inc2 = detector.evaluate_all(now=t0 + 2)
    assert snaps2[0].state == "NORMAL"
    assert inc2 == []

    # 3rd consecutive breach triggers OPEN incident
    snaps3, inc3 = detector.evaluate_all(now=t0 + 3)
    assert snaps3[0].state == "ALERTING"
    assert len(inc3) == 1
    assert inc3[0].action == "OPEN"

    # Advance past the 60s window and inject healthy traffic -> resolve after 2 checks
    t_recover = t0 + 65.0
    for i in range(10):
        detector.record(
            LogEvent(
                service_name="checkout",
                level="INFO",
                latency_ms=25.0,
                status_code=200,
                message="ok",
                timestamp=t_recover,
            )
        )

    snaps4, inc4 = detector.evaluate_all(now=t_recover)
    assert snaps4[0].state == "ALERTING"
    assert inc4 == []

    snaps5, inc5 = detector.evaluate_all(now=t_recover + 1)
    assert snaps5[0].state == "NORMAL"
    assert len(inc5) == 1
    assert inc5[0].action == "RESOLVE"
