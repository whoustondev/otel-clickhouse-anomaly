"""ClickHouse read/write helpers for OTel metrics, forecasts, and anomalies."""

from __future__ import annotations

import os
from datetime import datetime, timezone
from typing import Any

import clickhouse_connect
from clickhouse_connect.driver.client import Client

from detector.correlator import CorrelatedIncident
from detector.models.base import AnomalyRecord, ForecastRecord, SeriesPoint


def get_clickhouse_client() -> Client:
    return clickhouse_connect.get_client(
        host=os.getenv("CLICKHOUSE_HOST", "localhost"),
        port=int(os.getenv("CLICKHOUSE_HTTP_PORT", "8123")),
        username=os.getenv("CLICKHOUSE_USER", "default"),
        password=os.getenv("CLICKHOUSE_PASSWORD", ""),
        database=os.getenv("CLICKHOUSE_DATABASE", "otel"),
    )


def fetch_metric_series(
    client: Client,
    lookback_minutes: int = 360,
    metric_prefix: str = "network.device.",
) -> dict[tuple[str, str, str], list[SeriesPoint]]:
    """Query OTel gauge metrics grouped by (device_id, site, metric_name)."""
    query = """
    SELECT
        Attributes['device.id'] AS device_id,
        Attributes['site'] AS site,
        MetricName AS metric_name,
        toStartOfMinute(TimeUnix) AS ts,
        avg(Value) AS val
    FROM otel_metrics_gauge
    WHERE TimeUnix >= now() - INTERVAL %(lookback)s MINUTE
      AND startsWith(MetricName, %(prefix)s)
      AND Attributes['device.id'] != ''
    GROUP BY device_id, site, metric_name, ts
    ORDER BY device_id, metric_name, ts ASC
    """
    result = client.query(
        query,
        parameters={"lookback": lookback_minutes, "prefix": metric_prefix},
    )
    series: dict[tuple[str, str, str], list[SeriesPoint]] = {}
    for device_id, site, metric_name, ts, val in result.result_rows:
        if isinstance(ts, datetime) and ts.tzinfo is None:
            ts = ts.replace(tzinfo=timezone.utc)
        key = (str(device_id), str(site or "unknown"), str(metric_name))
        series.setdefault(key, []).append(SeriesPoint(ts=ts, value=float(val)))
    return series


def write_forecasts(client: Client, records: list[ForecastRecord]) -> int:
    if not records:
        return 0
    rows = [
        [
            r.ts,
            r.device_id,
            r.site,
            r.metric_name,
            r.actual,
            r.predicted,
            r.lower_bound,
            r.upper_bound,
            r.model_name,
        ]
        for r in records
    ]
    client.insert(
        "forecasts",
        rows,
        column_names=[
            "ts",
            "device_id",
            "site",
            "metric_name",
            "actual",
            "predicted",
            "lower_bound",
            "upper_bound",
            "model_name",
        ],
    )
    return len(rows)


def write_anomalies(client: Client, records: list[AnomalyRecord]) -> int:
    if not records:
        return 0
    rows = [
        [
            r.detected_at,
            r.device_id,
            r.site,
            r.metric_name,
            r.actual,
            r.predicted,
            r.lower_bound,
            r.upper_bound,
            r.score,
            r.severity,
            r.direction,
            r.model_name,
            r.details,
        ]
        for r in records
    ]
    client.insert(
        "anomalies",
        rows,
        column_names=[
            "detected_at",
            "device_id",
            "site",
            "metric_name",
            "actual",
            "predicted",
            "lower_bound",
            "upper_bound",
            "score",
            "severity",
            "direction",
            "model_name",
            "details",
        ],
    )
    return len(rows)


def write_incidents(client: Client, incidents: list[CorrelatedIncident]) -> int:
    if not incidents:
        return 0
    rows: list[list[Any]] = [
        [
            inc.incident_id,
            inc.window_start,
            inc.window_end,
            inc.device_id,
            inc.site,
            inc.metrics,
            inc.anomaly_count,
            inc.max_score,
            inc.severity,
            inc.summary,
            inc.model_name,
        ]
        for inc in incidents
    ]
    client.insert(
        "correlated_incidents",
        rows,
        column_names=[
            "incident_id",
            "window_start",
            "window_end",
            "device_id",
            "site",
            "metrics",
            "anomaly_count",
            "max_score",
            "severity",
            "summary",
            "model_name",
        ],
    )
    return len(rows)
