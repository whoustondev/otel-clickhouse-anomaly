"""API-key-protected HTTP API for querying anomalies, forecasts, and incidents."""

from __future__ import annotations

import os
import secrets
from dataclasses import asdict
from datetime import datetime
from typing import Any

from dotenv import load_dotenv
from fastapi import Depends, FastAPI, Header, HTTPException, Query, status
from pydantic import BaseModel

from detector.clickhouse_io import get_clickhouse_client
from detector.runner import run_detection_pass

load_dotenv()

app = FastAPI(
    title="OTel ClickHouse Anomaly Detection API",
    version="0.1.0",
    description=(
        "Query recent time-series anomalies, forecast bands, and multi-series "
        "correlated incidents stored in ClickHouse."
    ),
)


def require_api_key(x_api_key: str | None = Header(default=None, alias="X-API-Key")) -> str:
    expected = os.getenv("API_KEY", "").strip()
    if not expected:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="API_KEY is not configured on the server",
        )
    if not x_api_key or not secrets.compare_digest(x_api_key, expected):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or missing X-API-Key header",
        )
    return x_api_key


class AnomalyOut(BaseModel):
    detected_at: datetime
    device_id: str
    site: str
    metric_name: str
    actual: float
    predicted: float
    lower_bound: float
    upper_bound: float
    score: float
    severity: str
    direction: str
    model_name: str
    details: str


class IncidentOut(BaseModel):
    incident_id: str
    window_start: datetime
    window_end: datetime
    device_id: str
    site: str
    metrics: list[str]
    anomaly_count: int
    max_score: float
    severity: str
    summary: str
    model_name: str


class ForecastOut(BaseModel):
    ts: datetime
    device_id: str
    site: str
    metric_name: str
    actual: float
    predicted: float
    lower_bound: float
    upper_bound: float
    model_name: str


@app.get("/health")
def health() -> dict[str, Any]:
    ch_ok = False
    error = None
    try:
        client = get_clickhouse_client()
        ch_ok = client.command("SELECT 1") == 1
    except Exception as exc:
        error = str(exc)
    return {
        "status": "ok" if ch_ok else "degraded",
        "clickhouse": ch_ok,
        "forecast_model": os.getenv("FORECAST_MODEL", "statistical"),
        **({"error": error} if error else {}),
    }


@app.get("/v1/anomalies", response_model=list[AnomalyOut], dependencies=[Depends(require_api_key)])
def list_anomalies(
    device_id: str | None = Query(default=None),
    metric_name: str | None = Query(default=None),
    severity: str | None = Query(default=None),
    since_minutes: int = Query(default=360, ge=1, le=10080),
    limit: int = Query(default=100, ge=1, le=1000),
) -> list[AnomalyOut]:
    clauses = ["detected_at >= now() - INTERVAL %(since_minutes)s MINUTE"]
    params: dict[str, Any] = {"since_minutes": since_minutes, "limit": limit}
    if device_id:
        clauses.append("device_id = %(device_id)s")
        params["device_id"] = device_id
    if metric_name:
        clauses.append("metric_name = %(metric_name)s")
        params["metric_name"] = metric_name
    if severity:
        clauses.append("severity = %(severity)s")
        params["severity"] = severity

    where_sql = " AND ".join(clauses)
    query = f"""
    SELECT
        detected_at, device_id, site, metric_name,
        actual, predicted, lower_bound, upper_bound,
        score, severity, direction, model_name, details
    FROM anomalies FINAL
    WHERE {where_sql}
    ORDER BY detected_at DESC, score DESC
    LIMIT %(limit)s
    """
    client = get_clickhouse_client()
    rows = client.query(query, parameters=params).result_rows
    return [
        AnomalyOut(
            detected_at=r[0],
            device_id=r[1],
            site=r[2],
            metric_name=r[3],
            actual=r[4],
            predicted=r[5],
            lower_bound=r[6],
            upper_bound=r[7],
            score=r[8],
            severity=r[9],
            direction=r[10],
            model_name=r[11],
            details=r[12],
        )
        for r in rows
    ]


@app.get("/v1/incidents", response_model=list[IncidentOut], dependencies=[Depends(require_api_key)])
def list_incidents(
    device_id: str | None = Query(default=None),
    since_minutes: int = Query(default=360, ge=1, le=10080),
    limit: int = Query(default=50, ge=1, le=500),
) -> list[IncidentOut]:
    clauses = ["window_end >= now() - INTERVAL %(since_minutes)s MINUTE"]
    params: dict[str, Any] = {"since_minutes": since_minutes, "limit": limit}
    if device_id:
        clauses.append("device_id = %(device_id)s")
        params["device_id"] = device_id

    where_sql = " AND ".join(clauses)
    query = f"""
    SELECT
        incident_id, window_start, window_end, device_id, site,
        metrics, anomaly_count, max_score, severity, summary, model_name
    FROM correlated_incidents FINAL
    WHERE {where_sql}
    ORDER BY window_end DESC
    LIMIT %(limit)s
    """
    client = get_clickhouse_client()
    rows = client.query(query, parameters=params).result_rows
    return [
        IncidentOut(
            incident_id=r[0],
            window_start=r[1],
            window_end=r[2],
            device_id=r[3],
            site=r[4],
            metrics=list(r[5]),
            anomaly_count=int(r[6]),
            max_score=float(r[7]),
            severity=r[8],
            summary=r[9],
            model_name=r[10],
        )
        for r in rows
    ]


@app.get("/v1/forecasts", response_model=list[ForecastOut], dependencies=[Depends(require_api_key)])
def list_forecasts(
    device_id: str = Query(...),
    metric_name: str = Query(...),
    since_minutes: int = Query(default=360, ge=1, le=10080),
    limit: int = Query(default=500, ge=1, le=2000),
) -> list[ForecastOut]:
    query = """
    SELECT
        ts, device_id, site, metric_name,
        actual, predicted, lower_bound, upper_bound, model_name
    FROM forecasts FINAL
    WHERE device_id = %(device_id)s
      AND metric_name = %(metric_name)s
      AND ts >= now() - INTERVAL %(since_minutes)s MINUTE
    ORDER BY ts ASC
    LIMIT %(limit)s
    """
    client = get_clickhouse_client()
    rows = client.query(
        query,
        parameters={
            "device_id": device_id,
            "metric_name": metric_name,
            "since_minutes": since_minutes,
            "limit": limit,
        },
    ).result_rows
    return [
        ForecastOut(
            ts=r[0],
            device_id=r[1],
            site=r[2],
            metric_name=r[3],
            actual=r[4],
            predicted=r[5],
            lower_bound=r[6],
            upper_bound=r[7],
            model_name=r[8],
        )
        for r in rows
    ]


@app.post("/v1/detect", dependencies=[Depends(require_api_key)])
def trigger_detection() -> dict[str, Any]:
    summary = run_detection_pass()
    return asdict(summary)
