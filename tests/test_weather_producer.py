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
