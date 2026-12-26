"""weather-producer retries and the no-fake-fallback behavior."""

from __future__ import annotations

import random
import sys
from unittest.mock import MagicMock

import pytest
import requests

from producer import weather_producer


REAL = {
    "weather.temperature_c": 3.0,
    "weather.humidity_pct": 73.0,
    "weather.wind_speed_kmh": 12.6,
}

# Shape of a live Open-Meteo "current" response with all seven variables
# (values mirror a real Lakeland response).
FULL_CURRENT = {
    "temperature_2m": 12.2,
    "relative_humidity_2m": 81,
    "wind_speed_10m": 10.9,
    "pressure_msl": 1028.7,
    "precipitation": 0.0,
    "apparent_temperature": 10.5,
    "uv_index": 3.95,
}

FULL_REAL = {
    "weather.temperature_c": 12.2,
    "weather.humidity_pct": 81.0,
    "weather.wind_speed_kmh": 10.9,
    "weather.pressure_hpa": 1028.7,
    "weather.precipitation_mm": 0.0,
    "weather.feels_like_c": 10.5,
    "weather.uv_index": 3.95,
}


def _response(status: int, payload: dict | None = None) -> MagicMock:
    resp = MagicMock()
    resp.status_code = status
    if status >= 400:
        err = requests.HTTPError(f"{status} error")
        err.response = resp
        resp.raise_for_status.side_effect = err
    else:
        resp.raise_for_status.return_value = None
        resp.json.return_value = payload or {
            "current": {
                "temperature_2m": 3.0,
                "relative_humidity_2m": 73.0,
                "wind_speed_10m": 12.6,
            }
        }
    return resp


def test_retries_transient_503_and_succeeds(monkeypatch) -> None:
    monkeypatch.delenv("WEATHER_FETCH_RETRIES", raising=False)
    calls = {"n": 0}

    def fake_get(*args, **kwargs):
        calls["n"] += 1
        if calls["n"] == 1:
            return _response(503)
        return _response(200)

    sleeps: list[float] = []
    monkeypatch.setattr(weather_producer.requests, "get", fake_get)
    monkeypatch.setattr(weather_producer.time, "sleep", lambda s: sleeps.append(s))

    readings = weather_producer.fetch_open_meteo_with_retries(28.0395, -81.9498)
    assert readings == REAL
    assert calls["n"] == 2
    assert sleeps == [2.0]


def test_retries_connection_error_then_succeeds(monkeypatch) -> None:
    calls = {"n": 0}

    def fake_get(*args, **kwargs):
        calls["n"] += 1
        if calls["n"] < 3:
            raise requests.ConnectionError("connection reset")
        return _response(200)

    sleeps: list[float] = []
    monkeypatch.setattr(weather_producer.requests, "get", fake_get)

    readings = weather_producer.fetch_open_meteo_with_retries(
        28.0395, -81.9498, attempts=3, sleep=lambda s: sleeps.append(s)
    )
    assert readings == REAL
    assert calls["n"] == 3
    assert sleeps == [2.0, 5.0]


def test_does_not_retry_non_transient_404(monkeypatch) -> None:
    calls = {"n": 0}

    def fake_get(*args, **kwargs):
        calls["n"] += 1
        return _response(404)

    monkeypatch.setattr(weather_producer.requests, "get", fake_get)
    with pytest.raises(requests.HTTPError):
        weather_producer.fetch_open_meteo_with_retries(
            28.0395, -81.9498, attempts=3, sleep=lambda s: None
        )
    assert calls["n"] == 1


def _run_once(monkeypatch) -> None:
    monkeypatch.setattr(sys, "argv", ["weather_producer", "--once"])
    weather_producer.main()


def test_skips_emitting_when_retries_fail_and_fallback_disabled(monkeypatch) -> None:
    monkeypatch.delenv("WEATHER_ALLOW_SIMULATED_FALLBACK", raising=False)
    monkeypatch.setenv("WEATHER_FETCH_RETRIES", "3")
    calls = {"n": 0}

    def fake_get(*args, **kwargs):
        calls["n"] += 1
        return _response(503)

    sent = MagicMock(return_value=0)
    monkeypatch.setattr(weather_producer.requests, "get", fake_get)
    monkeypatch.setattr(weather_producer.time, "sleep", lambda s: None)
    monkeypatch.setattr(weather_producer, "send_otlp_metrics", sent)

    _run_once(monkeypatch)

    assert calls["n"] == 3
    sent.assert_not_called()


def test_opt_in_simulated_fallback_still_emits(monkeypatch) -> None:
    monkeypatch.setenv("WEATHER_ALLOW_SIMULATED_FALLBACK", "true")
    monkeypatch.setenv("WEATHER_FETCH_RETRIES", "2")

    def fake_get(*args, **kwargs):
        return _response(503)

    sent = MagicMock(return_value=3)
    monkeypatch.setattr(weather_producer.requests, "get", fake_get)
    monkeypatch.setattr(weather_producer.time, "sleep", lambda s: None)
    monkeypatch.setattr(weather_producer, "send_otlp_metrics", sent)

    _run_once(monkeypatch)

    sent.assert_called_once()
    points = sent.call_args.kwargs["points"]
    assert len(points) == 3
    assert {p.attributes["source"] for p in points} == {"simulated-fallback"}


def test_successful_poll_emits_open_meteo(monkeypatch) -> None:
    monkeypatch.delenv("WEATHER_ALLOW_SIMULATED_FALLBACK", raising=False)
    monkeypatch.setattr(weather_producer.requests, "get", lambda *a, **k: _response(200))
    sent = MagicMock(return_value=3)
    monkeypatch.setattr(weather_producer, "send_otlp_metrics", sent)

    _run_once(monkeypatch)

    points = sent.call_args.kwargs["points"]
    assert {p.attributes["source"] for p in points} == {"open-meteo"}
    assert {p.metric_name: p.value for p in points} == REAL


def test_fallback_disabled_by_default(monkeypatch) -> None:
    monkeypatch.delenv("WEATHER_ALLOW_SIMULATED_FALLBACK", raising=False)
    assert weather_producer.allow_simulated_fallback() is False
    collected = None
    monkeypatch.setattr(
        weather_producer,
        "fetch_open_meteo_with_retries",
        MagicMock(side_effect=requests.Timeout("timed out")),
    )
    collected = weather_producer.collect_reading(
        28.0395, -81.9498, "lakeland-fl", 0.0, random.Random(1)
    )
    assert collected is None


def test_live_poll_requests_all_seven_variables_in_one_request(monkeypatch) -> None:
    calls = []

    def fake_get(url, params=None, timeout=None):
        calls.append((url, params))
        return _response(200, {"current": dict(FULL_CURRENT)})

    monkeypatch.setattr(weather_producer.requests, "get", fake_get)
    readings = weather_producer.fetch_open_meteo(28.0395, -81.9498)

    assert len(calls) == 1
    url, params = calls[0]
    assert url == weather_producer.OPEN_METEO_URL
    requested = params["current"].split(",")
    assert requested == [
        "temperature_2m",
        "relative_humidity_2m",
        "wind_speed_10m",
        "pressure_msl",
        "precipitation",
        "apparent_temperature",
        "uv_index",
    ]
    # Open-Meteo counts a request with up to 10 variables as one API call.
    assert len(requested) <= 10
    assert "hourly" not in params
    assert readings == FULL_REAL


def test_parse_current_weather_maps_units_and_names() -> None:
    readings = weather_producer.parse_current_weather({"current": dict(FULL_CURRENT)})
    assert list(readings) == list(FULL_REAL)
    meta = weather_producer.WEATHER_METRIC_META
    assert meta["weather.pressure_hpa"][0] == "hPa"
    assert meta["weather.precipitation_mm"][0] == "mm"
    assert meta["weather.feels_like_c"][0] == "Cel"
    assert meta["weather.uv_index"][0] == "1"
    assert meta["weather.temperature_c"][0] == "Cel"
    assert meta["weather.wind_gusts_kmh"][0] == "km/h"


def test_missing_optional_variable_drops_only_that_metric() -> None:
    current = dict(FULL_CURRENT)
    current["uv_index"] = None
    del current["pressure_msl"]
    readings = weather_producer.parse_current_weather({"current": current})
    assert "weather.uv_index" not in readings
    assert "weather.pressure_hpa" not in readings
    assert readings["weather.temperature_c"] == 12.2
    assert readings["weather.feels_like_c"] == 10.5
    assert len(readings) == 5


def test_missing_required_variable_fails_the_poll() -> None:
    current = dict(FULL_CURRENT)
    del current["temperature_2m"]
    with pytest.raises(KeyError):
        weather_producer.parse_current_weather({"current": current})


def test_successful_poll_emits_seven_metrics_with_units(monkeypatch) -> None:
    monkeypatch.delenv("WEATHER_ALLOW_SIMULATED_FALLBACK", raising=False)
    monkeypatch.setattr(
        weather_producer.requests,
        "get",
        lambda *a, **k: _response(200, {"current": dict(FULL_CURRENT)}),
    )
    sent = MagicMock(return_value=7)
    monkeypatch.setattr(weather_producer, "send_otlp_metrics", sent)

    _run_once(monkeypatch)

    points = sent.call_args.kwargs["points"]
    assert len(points) == 7
    assert {p.attributes["source"] for p in points} == {"open-meteo"}
    assert {p.attributes["device.id"] for p in points} == {"weather-lakeland-fl"}
    assert {p.metric_name: p.value for p in points} == FULL_REAL
    units = {p.metric_name: p.unit for p in points}
    assert units == {
        "weather.temperature_c": "Cel",
        "weather.humidity_pct": "%",
        "weather.wind_speed_kmh": "km/h",
        "weather.pressure_hpa": "hPa",
        "weather.precipitation_mm": "mm",
        "weather.feels_like_c": "Cel",
        "weather.uv_index": "1",
    }
    assert all(p.description for p in points)


def test_otlp_payload_carries_weather_units() -> None:
    from producer.otlp_client import GaugePoint, build_otlp_request

    points = [
        GaugePoint(
            metric_name=name,
            value=value,
            timestamp_ns=1,
            attributes={"site": "lakeland-fl"},
            unit=weather_producer.WEATHER_METRIC_META[name][0],
            description=weather_producer.WEATHER_METRIC_META[name][1],
        )
        for name, value in FULL_REAL.items()
    ]
    req = build_otlp_request("weather-telemetry-producer", points)
    metrics = req.resource_metrics[0].scope_metrics[0].metrics
    assert {m.name: m.unit for m in metrics} == {
        "weather.temperature_c": "Cel",
        "weather.humidity_pct": "%",
        "weather.wind_speed_kmh": "km/h",
        "weather.pressure_hpa": "hPa",
        "weather.precipitation_mm": "mm",
        "weather.feels_like_c": "Cel",
        "weather.uv_index": "1",
    }
