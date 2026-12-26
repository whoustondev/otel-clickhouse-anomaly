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


WEATHER_METRIC_PREFIX = "weather."

# Sources written by weather_producer history backfills. They are hourly values
# (and hourly values interpolated to network timestamps), not the live 5-minute
# readings, so mixing them in would change the spacing of the weather series.
WEATHER_BACKFILL_SOURCES = ("open-meteo-hourly", "open-meteo-hourly-interpolated")

# simulated-fallback is a made-up reading written only when Open-Meteo failed and
# WEATHER_ALLOW_SIMULATED_FALLBACK was enabled. It is not real weather, so it must
# never be scored as a live weather anomaly.
WEATHER_EXCLUDED_SOURCES = WEATHER_BACKFILL_SOURCES + ("simulated-fallback",)


def fetch_metric_series(
    client: Client,
    lookback_minutes: int = 360,
    metric_prefix: str = "network.device.",
    exclude_sources: tuple[str, ...] = (),
) -> dict[tuple[str, str, str], list[SeriesPoint]]:
    """Query OTel gauge metrics grouped by (device_id, site, metric_name)."""
    source_filter = ""
    parameters: dict[str, Any] = {"lookback": lookback_minutes, "prefix": metric_prefix}
    if exclude_sources:
        source_filter = "AND Attributes['source'] NOT IN %(exclude_sources)s"
        parameters["exclude_sources"] = tuple(exclude_sources)
    query = f"""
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
      {source_filter}
    GROUP BY device_id, site, metric_name, ts
    ORDER BY device_id, metric_name, ts ASC
    """
    result = client.query(query, parameters=parameters)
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


def fetch_weather_series(
    client: Client,
    lookback_minutes: int = 360,
) -> dict[tuple[str, str, str], list[SeriesPoint]]:
    """Load live weather series (weather.temperature_c, weather.humidity_pct, ...).

    The weather producer tags each point with ``device.id = weather-<site>`` and
    ``site = <site>`` (Lakeland, FL: ``weather-lakeland-fl`` / ``lakeland-fl``), so
    weather entities never share a device_id with the simulated network devices.
    Points are bucketed by minute like network series; live readings arrive every
    5 minutes, so each bucket normally holds one reading.
    """
    return fetch_metric_series(
        client,
        lookback_minutes=lookback_minutes,
        metric_prefix=WEATHER_METRIC_PREFIX,
        exclude_sources=WEATHER_EXCLUDED_SOURCES,
    )
