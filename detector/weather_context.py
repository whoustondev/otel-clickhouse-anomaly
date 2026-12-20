"""Put weather next to network incidents, without claiming a cause.

For every correlated incident, this looks up the weather readings stored in
``otel.otel_metrics_gauge`` (Open-Meteo) during the incident window and during
the hour before it, and reports how each weather variable changed.

Limits: the network telemetry is simulated by the producer, and the simulated
devices are not tied to the weather location, so this is context for a dashboard,
not evidence that weather caused a network problem.

Usage:
  python -m detector.weather_context --lookback-minutes 1440
"""

from __future__ import annotations

import argparse
import json
from datetime import datetime, timedelta, timezone
from typing import Any

from dotenv import load_dotenv

from detector.clickhouse_io import get_clickhouse_client

load_dotenv()

WEATHER_METRICS = {
    "weather.temperature_c": "temperature_c",
    "weather.humidity_pct": "humidity_pct",
    "weather.wind_speed_kmh": "wind_speed_kmh",
    "weather.wind_gusts_kmh": "wind_gusts_kmh",
    "weather.precipitation_mm": "precipitation_mm",
}


def _aware(ts: datetime) -> datetime:
    return ts.replace(tzinfo=timezone.utc) if ts.tzinfo is None else ts


def load_weather(client: Any) -> dict[str, list[tuple[datetime, float, str]]]:
    rows = client.query(
        """
        SELECT MetricName, TimeUnix, avg(Value), any(Attributes['source'])
        FROM otel.otel_metrics_gauge
        WHERE startsWith(MetricName, 'weather.')
        GROUP BY MetricName, TimeUnix
        ORDER BY TimeUnix
        """
    ).result_rows
    series: dict[str, list[tuple[datetime, float, str]]] = {}
    for metric, ts, val, source in rows:
        series.setdefault(str(metric), []).append((_aware(ts), float(val), str(source)))
    return series


def _preferred(points: list[tuple[datetime, float, str]]) -> list[tuple[datetime, float, str]]:
    """Prefer interpolated hourly history (dense) over sparse live readings."""
    interp = [p for p in points if p[2] == "open-meteo-hourly-interpolated"]
    return interp or points


def incident_weather_context(client: Any, lookback_minutes: int = 1440) -> list[dict[str, Any]]:
    incidents = client.query(
        """
        SELECT model_name, device_id, site, window_start, window_end, severity
        FROM otel.correlated_incidents FINAL
        WHERE window_end >= now() - INTERVAL %(l)s MINUTE
        ORDER BY window_start, model_name
        """,
        parameters={"l": lookback_minutes},
    ).result_rows
    weather = {m: _preferred(v) for m, v in load_weather(client).items()}
    out = []
    for model, device, site, start, end, severity in incidents:
        start, end = _aware(start), _aware(end)
        before_start = start - timedelta(hours=1)
        ctx: dict[str, Any] = {
            "model_name": model,
            "device_id": device,
            "site": site,
            "window_start": start.isoformat(),
            "window_end": end.isoformat(),
            "severity": severity,
            "weather": {},
        }
        for metric, points in weather.items():
            during = [v for ts, v, _ in points if start - timedelta(minutes=1) <= ts <= end + timedelta(minutes=1)]
            before = [v for ts, v, _ in points if before_start <= ts < start]
            if not during:
                continue
            entry = {
                "during_mean": round(sum(during) / len(during), 2),
                "during_min": round(min(during), 2),
                "during_max": round(max(during), 2),
                "samples_during": len(during),
                "source": points[0][2],
            }
            if before:
                entry["hour_before_mean"] = round(sum(before) / len(before), 2)
                entry["change_vs_hour_before"] = round(entry["during_mean"] - entry["hour_before_mean"], 2)
            ctx["weather"][WEATHER_METRICS.get(metric, metric)] = entry
        out.append(ctx)
    return out


def weather_summary(client: Any) -> dict[str, Any]:
    weather = load_weather(client)
    summary = {}
    for metric, points in sorted(weather.items()):
        by_source: dict[str, list[float]] = {}
        for _, v, src in points:
            by_source.setdefault(src, []).append(v)
        summary[metric] = {
            src: {"count": len(vals), "min": round(min(vals), 2), "max": round(max(vals), 2)}
            for src, vals in by_source.items()
        }
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description="Weather context for correlated network incidents")
    parser.add_argument("--lookback-minutes", type=int, default=1440)
    parser.add_argument("--json-out", default="")
    args = parser.parse_args()
    client = get_clickhouse_client()
    report = {
        "weather_readings": weather_summary(client),
        "incidents": incident_weather_context(client, args.lookback_minutes),
        "note": (
            "Network telemetry is simulated and not tied to the weather location; "
            "weather is shown as context only."
        ),
    }
    text = json.dumps(report, indent=2)
    print(text)
    if args.json_out:
        with open(args.json_out, "w", encoding="utf-8") as fh:
            fh.write(text + "\n")


if __name__ == "__main__":
    main()
