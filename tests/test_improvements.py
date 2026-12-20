"""Tests for ground-truth labels, model comparison helpers, evaluation, and incident summaries."""

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pytest

from detector.correlator import describe_incident, detect_correlated_incidents
from detector.evaluate import BACKFILL_SCHEDULE, score_model
from detector.models import build_forecaster
from detector.models.base import SeriesPoint
from detector.models.foundation import ChronosForecaster, RollingQuantileForecaster, TimesFM25Forecaster
from producer.network_producer import LABEL_METRIC, generate_backfill_points

ROOT = Path(__file__).resolve().parents[1]
START = datetime(2026, 12, 19, 12, 0, tzinfo=timezone.utc)


def test_backfill_emits_ground_truth_labels_for_injected_points() -> None:
    points = generate_backfill_points(hours=6, step_seconds=60, seed=42)
    labels = [p for p in points if p.metric_name == LABEL_METRIC]
    readings = [p for p in points if p.metric_name != LABEL_METRIC]
    assert len(labels) == len(readings) == 4332
    injected = [p for p in labels if p.value == 1.0]
    # 10*3 (core flap) + 8*2 (wan) + 5 (edge) + 5 (firewall) + 4*2 (core blip)
    assert len(injected) == 64
    by_device_metric: dict[tuple[str, str], int] = {}
    for p in injected:
        key = (p.attributes["device.id"], p.attributes["target.metric"])
        by_device_metric[key] = by_device_metric.get(key, 0) + 1
    assert by_device_metric[("core-rtr-01", "network.device.latency_ms")] == 14
    assert by_device_metric[("edge-sw-02", "network.device.interface_errors")] == 5
    assert ("dc-fw-04", "network.device.packet_loss_pct") not in by_device_metric


def test_labels_do_not_change_generated_readings() -> None:
    with_labels = generate_backfill_points(seed=42, emit_labels=True)
    without = generate_backfill_points(seed=42, emit_labels=False)
    a = [(p.metric_name, p.value) for p in with_labels if p.metric_name != LABEL_METRIC]
    b = [(p.metric_name, p.value) for p in without]
    assert a == b
    assert all(p.metric_name != LABEL_METRIC for p in without)


def test_schedule_matches_generated_labels() -> None:
    points = generate_backfill_points(hours=6, step_seconds=60, seed=42)
    labels = [p for p in points if p.metric_name == LABEL_METRIC]
    end_ns = max(p.timestamp_ns for p in labels)
    for p in labels:
        minutes_ago = (end_ns - p.timestamp_ns) / 60e9
        expected = any(
            p.attributes["device.id"] == d
            and lo <= minutes_ago <= hi
            and p.attributes["target.metric"].split(".")[-1] in metrics
            for d, lo, hi, metrics in BACKFILL_SCHEDULE
        )
        assert (p.value == 1.0) == expected


def test_score_model_counts_precision_and_recall() -> None:
    keys = [("d1", "m", START + timedelta(minutes=i)) for i in range(10)]
    labels = {k: i in (3, 4, 5) for i, k in enumerate(keys)}
    detected = {keys[3], keys[4], keys[8]}  # 2 TP, 1 FP, 1 FN
    rows = score_model("m", labels, set(keys), detected, "test")
    overall = rows[0]
    assert (overall.true_positives, overall.false_positives, overall.false_negatives) == (2, 1, 1)
    assert overall.true_negatives == 6
    assert overall.precision == pytest.approx(2 / 3, abs=1e-4)
    assert overall.recall == pytest.approx(2 / 3, abs=1e-4)
    assert overall.false_positive_rate == pytest.approx(1 / 7, abs=1e-4)


class _FlatBandForecaster(RollingQuantileForecaster):
    """Fake foundation model: median 10, band 9..11, regardless of context."""

    name = "fake-band"

    def __init__(self, **kw):
        super().__init__(context_length=8, horizon=4, **kw)
        self.contexts: list[np.ndarray] = []

    def _forecast_batch(self, contexts, steps):
        self.contexts.extend(contexts)
        n = len(contexts)
        return np.full((n, steps), 9.0), np.full((n, steps), 10.0), np.full((n, steps), 11.0)


def test_rolling_quantile_forecaster_flags_band_breaches_and_masks_them() -> None:
    values = [10.0 + (i % 2) * 0.1 for i in range(30)]
    values[15] = 40.0
    values[16] = 41.0
    points = [SeriesPoint(START + timedelta(minutes=i), v) for i, v in enumerate(values)]
    model = _FlatBandForecaster(z_threshold=3.5)
    forecasts, anomalies = model.evaluate("d", "s", "network.device.latency_ms", points)
    assert len(forecasts) == 30 - 8
    assert {int((a.detected_at - START).total_seconds() // 60) for a in anomalies} == {15, 16}
    # Contexts used after the spike must not contain the flagged spike values.
    assert all(40.0 not in c and 41.0 not in c for c in model.contexts)


def test_evaluate_many_matches_single_series() -> None:
    pts = [SeriesPoint(START + timedelta(minutes=i), 10.0 + (i % 3) * 0.2) for i in range(25)]
    model = _FlatBandForecaster()
    single = model.evaluate("d", "s", "m", pts)
    many = model.evaluate_many({("d", "s", "m"): pts, ("e", "s", "m"): pts})
    assert many[("d", "s", "m")] == single
    assert len(many[("e", "s", "m")][0]) == len(single[0])


def test_build_forecaster_names() -> None:
    assert isinstance(build_forecaster("chronos"), ChronosForecaster)
    assert isinstance(build_forecaster("timesfm25"), TimesFM25Forecaster)
    with pytest.raises(ValueError):
        TimesFM25Forecaster(model_id="google/timesfm-3.0")


def _anomaly(minute: int, metric: str, actual: float, predicted: float, direction: str, score: float):
    from detector.models.base import AnomalyRecord

    return AnomalyRecord(
        detected_at=START + timedelta(minutes=minute),
        device_id="edge-sw-02",
        site="us-east",
        metric_name=f"network.device.{metric}",
        actual=actual,
        predicted=predicted,
        lower_bound=0.0,
        upper_bound=predicted * 2,
        score=score,
        severity="high",
        direction=direction,
        model_name="statistical-robust-zscore",
    )


def test_incident_summary_is_plain_language_and_respects_direction() -> None:
    anomalies = [
        _anomaly(0, "interface_errors", 44.7, 0.54, "above", 192.3),
        _anomaly(1, "interface_errors", 41.2, 0.54, "above", 180.0),
        _anomaly(1, "latency_ms", 3.73, 4.28, "below", 4.9),
    ]
    incidents = detect_correlated_incidents(anomalies)
    assert len(incidents) == 1
    s = incidents[0].summary
    assert "interface errors rose to 44.7" in s
    assert "latency fell to 3.73 ms" in s
    assert "The only metric that rose above its expected range during this window was interface errors." in s
    assert "latency dipped below" in s
    assert "spiked together" not in s


def test_incident_ids_differ_between_models() -> None:
    from dataclasses import replace

    a = [_anomaly(0, "latency_ms", 100, 12, "above", 20), _anomaly(0, "packet_loss_pct", 7, 0.1, "above", 20)]
    b = [replace(x, model_name="chronos-bolt-tiny") for x in a]
    ida = detect_correlated_incidents(a)[0].incident_id
    idb = detect_correlated_incidents(b)[0].incident_id
    assert ida != idb


def test_dashboard_has_comparison_and_weather_panels() -> None:
    dash = json.loads((ROOT / "grafana/provisioning/dashboards/network-anomalies.json").read_text())
    titles = [p["title"] for p in dash["panels"]]
    assert any("Forecast Bands of All Models" in t for t in titles)
    assert any("Detection Quality" in t for t in titles)
    assert any(t.startswith("Weather at Lakeland") for t in titles)
    assert any(v["name"] == "model" for v in dash["templating"]["list"])
    sql = " ".join(t.get("rawSql", "") for p in dash["panels"] for t in p.get("targets", []))
    assert "now() - INTERVAL 6 HOUR" not in sql


def test_schema_keeps_models_side_by_side() -> None:
    ddl = (ROOT / "clickhouse/init/01_init.sql").read_text()
    assert "ORDER BY (metric_name, device_id, ts, model_name)" in ddl
    assert "ORDER BY (metric_name, device_id, detected_at, model_name)" in ddl
    assert "otel.model_evaluation" in ddl
