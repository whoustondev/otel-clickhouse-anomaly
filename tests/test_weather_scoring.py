"""Weather (weather.*) series loading, scoring, correlation, and API serialization."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock, patch

import numpy as np
from fastapi.testclient import TestClient

from api.main import app
from detector import runner
from detector.clickhouse_io import WEATHER_BACKFILL_SOURCES, WEATHER_EXCLUDED_SOURCES, fetch_weather_series
from detector.correlator import detect_correlated_incidents
from detector.models.base import AnomalyRecord
from detector.models.statistical import StatisticalForecaster

START = datetime(2026, 12, 24, 0, 0, tzinfo=timezone.utc)
WEATHER_DEVICE = "weather-lakeland-fl"


def _weather_series(n: int = 72, spike_at: int | None = None, spike: float = 12.0, base: float = 20.0):
    """5-minute weather readings with small noise, optionally one spike."""
    from detector.models.base import SeriesPoint

    rng = np.random.default_rng(7)
    pts = []
    for i in range(n):
        v = base + float(rng.normal(0, 0.3))
        if spike_at is not None and i == spike_at:
            v += spike
        pts.append(SeriesPoint(ts=START + timedelta(minutes=5 * i), value=round(v, 2)))
    return pts


def _anomaly(device: str, metric: str, minute: int, direction: str = "above") -> AnomalyRecord:
    return AnomalyRecord(
        detected_at=START + timedelta(minutes=minute),
        device_id=device,
        site="lakeland-fl" if device.startswith("weather-") else "us-east",
        metric_name=metric,
        actual=10.0,
        predicted=5.0,
        lower_bound=3.0,
        upper_bound=7.0,
        score=6.0,
        severity="high",
        direction=direction,
        model_name="statistical-robust-zscore",
    )


def test_fetch_weather_series_uses_weather_prefix_and_skips_backfill_sources() -> None:
    client = MagicMock()
    result = MagicMock()
    result.result_rows = [
        (WEATHER_DEVICE, "lakeland-fl", "weather.temperature_c", START, 21.5),
        (WEATHER_DEVICE, "lakeland-fl", "weather.temperature_c", START + timedelta(minutes=5), 21.7),
        (WEATHER_DEVICE, "lakeland-fl", "weather.humidity_pct", START, 70.0),
    ]
    client.query.return_value = result

    series = fetch_weather_series(client, lookback_minutes=360)

    sql = client.query.call_args.args[0]
    params = client.query.call_args.kwargs["parameters"]
    assert params["prefix"] == "weather."
    assert tuple(params["exclude_sources"]) == WEATHER_EXCLUDED_SOURCES
    assert "simulated-fallback" in params["exclude_sources"]
    assert set(WEATHER_BACKFILL_SOURCES) <= set(params["exclude_sources"])
    assert "Attributes['source'] NOT IN" in sql
    assert "toStartOfMinute(TimeUnix)" in sql
    assert set(series) == {
        (WEATHER_DEVICE, "lakeland-fl", "weather.temperature_c"),
        (WEATHER_DEVICE, "lakeland-fl", "weather.humidity_pct"),
    }
    assert len(series[(WEATHER_DEVICE, "lakeland-fl", "weather.temperature_c")]) == 2


def test_statistical_model_scores_weather_spike_on_five_minute_cadence() -> None:
    points = _weather_series(spike_at=50)
    forecasts, anomalies = StatisticalForecaster().evaluate(
        WEATHER_DEVICE, "lakeland-fl", "weather.temperature_c", points
    )
    assert len(forecasts) == len(points)
    assert all(f.device_id == WEATHER_DEVICE and f.metric_name == "weather.temperature_c" for f in forecasts)
    flagged = [a for a in anomalies if a.detected_at == points[50].ts]
    assert len(flagged) == 1
    assert flagged[0].direction == "above"
    assert flagged[0].site == "lakeland-fl"


def test_short_weather_series_is_not_scored_until_min_history() -> None:
    # min_history is 12 readings = about 1 hour at the 5-minute cadence.
    forecasts, anomalies = StatisticalForecaster().evaluate(
        WEATHER_DEVICE, "lakeland-fl", "weather.wind_speed_kmh", _weather_series(n=8)
    )
    assert forecasts == [] and anomalies == []


def _run_pass(monkeypatch, weather_rows: bool = True):
    net_key = ("core-rtr-01", "us-east", "network.device.latency_ms")
    wx_key = (WEATHER_DEVICE, "lakeland-fl", "weather.temperature_c")
    monkeypatch.setattr(runner, "get_clickhouse_client", lambda: MagicMock())
    monkeypatch.setattr(runner, "ensure_schema", lambda client: [])
    monkeypatch.setattr(runner, "fetch_metric_series", lambda client, lookback_minutes: {net_key: _weather_series()})
    calls = {"weather": 0}

    def fake_weather(client, lookback_minutes):
        calls["weather"] += 1
        return {wx_key: _weather_series(spike_at=50)} if weather_rows else {}

    monkeypatch.setattr(runner, "fetch_weather_series", fake_weather)
    written = {"forecasts": [], "anomalies": [], "incidents": []}
    monkeypatch.setattr(runner, "write_forecasts", lambda c, r: written["forecasts"].extend(r) or len(r))
    monkeypatch.setattr(runner, "write_anomalies", lambda c, r: written["anomalies"].extend(r) or len(r))
    monkeypatch.setattr(runner, "write_incidents", lambda c, r: written["incidents"].extend(r) or len(r))
    summary = runner.run_detection_pass(model_name="statistical")
    return summary, written, calls


def test_detection_pass_scores_weather_and_network_together(monkeypatch) -> None:
    monkeypatch.delenv("DETECTOR_SCORE_WEATHER", raising=False)
    summary, written, calls = _run_pass(monkeypatch)
    assert calls["weather"] == 1
    assert summary.series_evaluated == 2
    devices = {f.device_id for f in written["forecasts"]}
    assert devices == {"core-rtr-01", WEATHER_DEVICE}
    assert any(a.metric_name == "weather.temperature_c" for a in written["anomalies"])


def test_detection_pass_can_disable_weather_scoring(monkeypatch) -> None:
    monkeypatch.setenv("DETECTOR_SCORE_WEATHER", "false")
    summary, written, calls = _run_pass(monkeypatch)
    assert calls["weather"] == 0
    assert summary.series_evaluated == 1
    assert {f.device_id for f in written["forecasts"]} == {"core-rtr-01"}


def test_weather_and_network_anomalies_do_not_form_shared_incidents() -> None:
    anomalies = [
        _anomaly("core-rtr-01", "network.device.latency_ms", 0),
        _anomaly(WEATHER_DEVICE, "weather.temperature_c", 1),
        _anomaly(WEATHER_DEVICE, "weather.humidity_pct", 3, direction="below"),
    ]
    incidents = detect_correlated_incidents(anomalies, window_seconds=300)
    assert len(incidents) == 1
    inc = incidents[0]
    assert inc.device_id == WEATHER_DEVICE
    assert inc.metrics == ["weather.humidity_pct", "weather.temperature_c"]
    assert inc.summary.startswith("Weather at lakeland-fl (weather-lakeland-fl)")
    assert "network" in inc.summary  # says weather is scored separately from network devices
    assert "traffic" not in inc.summary and "link" not in inc.summary


def test_weather_metric_on_same_device_id_still_not_merged_with_network() -> None:
    anomalies = [
        _anomaly("shared-id", "network.device.latency_ms", 0),
        _anomaly("shared-id", "weather.temperature_c", 1),
    ]
    assert detect_correlated_incidents(anomalies, window_seconds=300) == []


def test_network_incident_summary_unchanged_by_weather_split() -> None:
    anomalies = [
        _anomaly("core-rtr-01", "network.device.latency_ms", 0),
        _anomaly("core-rtr-01", "network.device.packet_loss_pct", 2),
        _anomaly(WEATHER_DEVICE, "weather.wind_speed_kmh", 1),
    ]
    incidents = detect_correlated_incidents(anomalies, window_seconds=300)
    assert [i.device_id for i in incidents] == ["core-rtr-01"]
    assert incidents[0].summary.startswith("On core-rtr-01 (us-east)")


def test_api_serializes_weather_anomalies_forecasts_and_incidents(monkeypatch) -> None:
    monkeypatch.setenv("API_KEY", "test-secret-key")
    headers = {"X-API-Key": "test-secret-key"}
    client = TestClient(app)

    mock_ch = MagicMock()
    res = MagicMock()
    res.result_rows = [
        (START, WEATHER_DEVICE, "lakeland-fl", "weather.temperature_c", 33.0, 21.0, 18.0, 24.0,
         9.1, "critical", "above", "statistical-robust-zscore", "actual=33.000 outside [18.000, 24.000]")
    ]
    mock_ch.query.return_value = res
    with patch("api.main.get_clickhouse_client", return_value=mock_ch):
        resp = client.get("/v1/anomalies", params={"device_id": WEATHER_DEVICE}, headers=headers)
    assert resp.status_code == 200
    assert resp.json()[0]["device_id"] == WEATHER_DEVICE
    assert resp.json()[0]["metric_name"] == "weather.temperature_c"

    res.result_rows = [
        (START, WEATHER_DEVICE, "lakeland-fl", "weather.humidity_pct", 70.0, 69.0, 60.0, 78.0,
         "statistical-robust-zscore")
    ]
    with patch("api.main.get_clickhouse_client", return_value=mock_ch):
        resp = client.get(
            "/v1/forecasts",
            params={"device_id": WEATHER_DEVICE, "metric_name": "weather.humidity_pct"},
            headers=headers,
        )
    assert resp.status_code == 200
    assert resp.json()[0]["metric_name"] == "weather.humidity_pct"

    res.result_rows = [
        ("abc123", START, START + timedelta(minutes=5), WEATHER_DEVICE, "lakeland-fl",
         ["weather.humidity_pct", "weather.temperature_c"], 2, 6.0, "high",
         "Weather at lakeland-fl (weather-lakeland-fl): ...", "statistical-robust-zscore")
    ]
    with patch("api.main.get_clickhouse_client", return_value=mock_ch):
        resp = client.get("/v1/incidents", headers=headers)
    assert resp.status_code == 200
    assert resp.json()[0]["metrics"] == ["weather.humidity_pct", "weather.temperature_c"]


NEW_WEATHER_METRICS = (
    "weather.pressure_hpa",
    "weather.precipitation_mm",
    "weather.feels_like_c",
    "weather.uv_index",
)


def test_fetch_weather_series_groups_the_new_metrics() -> None:
    client = MagicMock()
    result = MagicMock()
    rows = []
    for metric in ("weather.temperature_c",) + NEW_WEATHER_METRICS:
        rows.append((WEATHER_DEVICE, "lakeland-fl", metric, START, 1.0))
        rows.append((WEATHER_DEVICE, "lakeland-fl", metric, START + timedelta(minutes=5), 1.5))
    result.result_rows = rows
    client.query.return_value = result

    series = fetch_weather_series(client, lookback_minutes=360)

    assert client.query.call_args.kwargs["parameters"]["prefix"] == "weather."
    assert set(series) == {(WEATHER_DEVICE, "lakeland-fl", m) for m in ("weather.temperature_c",) + NEW_WEATHER_METRICS}
    assert all(len(points) == 2 for points in series.values())


def test_statistical_model_scores_each_new_weather_metric() -> None:
    for metric in NEW_WEATHER_METRICS:
        points = _weather_series(spike_at=50)
        forecasts, anomalies = StatisticalForecaster().evaluate(
            WEATHER_DEVICE, "lakeland-fl", metric, points
        )
        assert len(forecasts) == len(points), metric
        assert all(f.metric_name == metric for f in forecasts)
        flagged = [a for a in anomalies if a.detected_at == points[50].ts]
        assert len(flagged) == 1, metric
        assert flagged[0].metric_name == metric


def test_detection_pass_scores_all_seven_weather_metrics(monkeypatch) -> None:
    monkeypatch.delenv("DETECTOR_SCORE_WEATHER", raising=False)
    metrics = (
        "weather.temperature_c",
        "weather.humidity_pct",
        "weather.wind_speed_kmh",
    ) + NEW_WEATHER_METRICS
    weather = {(WEATHER_DEVICE, "lakeland-fl", m): _weather_series() for m in metrics}
    monkeypatch.setattr(runner, "get_clickhouse_client", lambda: MagicMock())
    monkeypatch.setattr(runner, "ensure_schema", lambda client: [])
    monkeypatch.setattr(runner, "fetch_metric_series", lambda client, lookback_minutes: {})
    monkeypatch.setattr(runner, "fetch_weather_series", lambda client, lookback_minutes: dict(weather))
    written = []
    monkeypatch.setattr(runner, "write_forecasts", lambda c, r: written.extend(r) or len(r))
    monkeypatch.setattr(runner, "write_anomalies", lambda c, r: len(r))
    monkeypatch.setattr(runner, "write_incidents", lambda c, r: len(r))

    summary = runner.run_detection_pass(model_name="statistical")

    assert summary.series_evaluated == 7
    assert {f.metric_name for f in written} == set(metrics)


def test_weather_incident_summary_labels_new_metrics() -> None:
    anomalies = [
        _anomaly(WEATHER_DEVICE, "weather.pressure_hpa", 0, direction="below"),
        _anomaly(WEATHER_DEVICE, "weather.feels_like_c", 1),
        _anomaly(WEATHER_DEVICE, "weather.precipitation_mm", 2),
        _anomaly(WEATHER_DEVICE, "weather.uv_index", 3),
    ]
    incidents = detect_correlated_incidents(anomalies, window_seconds=300)
    assert len(incidents) == 1
    summary = incidents[0].summary
    assert "barometric pressure fell to" in summary and "hPa" in summary
    assert "feels-like temperature rose to" in summary and "°C" in summary
    assert "precipitation rose to" in summary and "mm" in summary
    assert "UV index rose to" in summary
    assert "pressure_hpa" not in summary and "feels_like_c" not in summary
