"""Unit tests for statistical anomaly detection and multi-series correlation."""

from datetime import datetime, timedelta, timezone

from detector.correlator import detect_correlated_incidents
from detector.models.base import SeriesPoint
from detector.models.statistical import StatisticalForecaster


def _make_series(values: list[float], start: datetime) -> list[SeriesPoint]:
    return [
        SeriesPoint(ts=start + timedelta(minutes=i), value=v)
        for i, v in enumerate(values)
    ]


def test_statistical_forecaster_detects_injected_spike() -> None:
    start = datetime(2026, 12, 19, 12, 0, tzinfo=timezone.utc)
    baseline = [12.0 + (i % 3) * 0.2 for i in range(60)]
    # Inject a 3-minute latency spike
    baseline[40] = 95.0
    baseline[41] = 102.0
    baseline[42] = 88.0

    forecaster = StatisticalForecaster(z_threshold=3.5)
    forecasts, anomalies = forecaster.evaluate(
        "core-rtr-01", "us-east", "network.device.latency_ms", _make_series(baseline, start)
    )

    assert len(forecasts) == 60
    detected_minutes = {int((a.detected_at - start).total_seconds() // 60) for a in anomalies}
    assert {40, 41, 42}.issubset(detected_minutes)
    assert all(a.direction == "above" for a in anomalies if a.actual > 80)
    assert all(a.score >= 3.5 for a in anomalies)


def test_correlator_groups_multi_metric_incident_on_same_device() -> None:
    start = datetime(2026, 12, 19, 12, 0, tzinfo=timezone.utc)
    forecaster = StatisticalForecaster(z_threshold=3.5)

    lat_vals = [12.0 + (i % 2) * 0.3 for i in range(50)]
    loss_vals = [0.08 + (i % 2) * 0.01 for i in range(50)]
    lat_vals[35] = 110.0
    loss_vals[36] = 7.5

    _, lat_anoms = forecaster.evaluate(
        "core-rtr-01", "us-east", "network.device.latency_ms", _make_series(lat_vals, start)
    )
    _, loss_anoms = forecaster.evaluate(
        "core-rtr-01", "us-east", "network.device.packet_loss_pct", _make_series(loss_vals, start)
    )

    incidents = detect_correlated_incidents(lat_anoms + loss_anoms, window_seconds=300)
    assert len(incidents) == 1
    assert incidents[0].device_id == "core-rtr-01"
    assert set(incidents[0].metrics) == {
        "network.device.latency_ms",
        "network.device.packet_loss_pct",
    }
