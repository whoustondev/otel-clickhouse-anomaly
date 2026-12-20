"""Unit tests for API key authentication and response serialization."""

from datetime import datetime, timezone
from unittest.mock import MagicMock, patch

from fastapi.testclient import TestClient

from api.main import app

client = TestClient(app)


def test_anomalies_rejects_missing_or_wrong_api_key(monkeypatch) -> None:
    monkeypatch.setenv("API_KEY", "test-secret-key")

    resp_missing = client.get("/v1/anomalies")
    assert resp_missing.status_code == 401

    resp_wrong = client.get("/v1/anomalies", headers={"X-API-Key": "wrong"})
    assert resp_wrong.status_code == 401


def test_anomalies_returns_records_with_valid_api_key(monkeypatch) -> None:
    monkeypatch.setenv("API_KEY", "test-secret-key")

    mock_ch = MagicMock()
    mock_result = MagicMock()
    mock_result.result_rows = [
        (
            datetime(2026, 12, 19, 15, 0, tzinfo=timezone.utc),
            "core-rtr-01",
            "us-east",
            "network.device.latency_ms",
            98.4,
            12.1,
            10.5,
            13.7,
            18.2,
            "critical",
            "above",
            "statistical-robust-zscore",
            "actual=98.400 outside [10.500, 13.700]",
        )
    ]
    mock_ch.query.return_value = mock_result

    with patch("api.main.get_clickhouse_client", return_value=mock_ch):
        resp = client.get("/v1/anomalies", headers={"X-API-Key": "test-secret-key"})

    assert resp.status_code == 200
    body = resp.json()
    assert len(body) == 1
    assert body[0]["device_id"] == "core-rtr-01"
    assert body[0]["severity"] == "critical"
    assert body[0]["score"] == 18.2
