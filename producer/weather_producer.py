"""Optional weather telemetry producer using Open-Meteo (no API key required).

Polls current temperature, relative humidity, wind speed, barometric pressure,
precipitation, feels-like temperature, and UV index for an outdoor site
(default: Lakeland, FL) in one Open-Meteo request and emits them via OTLP/HTTP
to the OpenTelemetry Collector. Useful as external environmental context / covariates for outdoor
network equipment. ``--simulate`` emits simulated readings on purpose.

If Open-Meteo returns a transient error (HTTP 5xx, 429, connection or timeout
errors), the request is retried with a short backoff (``WEATHER_FETCH_RETRIES``,
default 3 attempts). If it still fails, a simulated reading is emitted only when
``WEATHER_ALLOW_SIMULATED_FALLBACK`` is true. Otherwise the poll is skipped, so a
made-up reading is never stored as if it were real weather.
"""

from __future__ import annotations

import argparse
import bisect
import logging
import math
import os
import random
import time
from datetime import datetime, timezone

import requests
from dotenv import load_dotenv

from producer.otlp_client import GaugePoint, send_otlp_metrics

load_dotenv()
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [weather-producer] %(message)s",
)
logger = logging.getLogger(__name__)

OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"


DEFAULT_FETCH_RETRIES = 3
# Seconds to wait before the 2nd and 3rd attempts; later attempts reuse the last delay.
RETRY_BACKOFF_SECONDS = (2.0, 5.0)


def env_flag(name: str, default: bool = False) -> bool:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def fetch_retries() -> int:
    """Total Open-Meteo attempts per poll (WEATHER_FETCH_RETRIES, default 3, at least 1)."""
    raw = os.getenv("WEATHER_FETCH_RETRIES", "").strip()
    if not raw:
        return DEFAULT_FETCH_RETRIES
    try:
        return max(1, int(raw))
    except ValueError:
        logger.warning("Invalid WEATHER_FETCH_RETRIES=%r; using %d", raw, DEFAULT_FETCH_RETRIES)
        return DEFAULT_FETCH_RETRIES


def allow_simulated_fallback() -> bool:
    """Whether a failed Open-Meteo poll may emit a simulated reading (default: no)."""
    return env_flag("WEATHER_ALLOW_SIMULATED_FALLBACK", default=False)


def is_transient_error(exc: BaseException) -> bool:
    """HTTP 5xx, 429, connection errors, and timeouts are worth retrying."""
    if isinstance(exc, (requests.ConnectionError, requests.Timeout)):
        return True
    if isinstance(exc, requests.HTTPError) and exc.response is not None:
        status = exc.response.status_code
        return status == 429 or status >= 500
    return False


# Live "current" variables requested in ONE Open-Meteo /v1/forecast request.
# 7 variables is within Open-Meteo's limit of 10 variables per API call, so each
# poll still counts as 1.0 API call. uv_index is available directly in ``current``.
# Open-Meteo variable -> (metric name, UCUM unit, description, required)
CURRENT_VARIABLES: dict[str, tuple[str, str, str, bool]] = {
    "temperature_2m": ("weather.temperature_c", "Cel", "Air temperature at 2 m", True),
    "relative_humidity_2m": ("weather.humidity_pct", "%", "Relative humidity at 2 m", True),
    "wind_speed_10m": ("weather.wind_speed_kmh", "km/h", "Wind speed at 10 m", True),
    "pressure_msl": (
        "weather.pressure_hpa",
        "hPa",
        "Atmospheric pressure reduced to mean sea level",
        False,
    ),
    "precipitation": (
        "weather.precipitation_mm",
        "mm",
        "Precipitation (rain, showers, snow) summed over the preceding hour",
        False,
    ),
    "apparent_temperature": (
        "weather.feels_like_c",
        "Cel",
        "Apparent (feels-like) temperature combining wind chill, humidity, and solar radiation",
        False,
    ),
    "uv_index": ("weather.uv_index", "1", "UV index", False),
}

CURRENT_QUERY = ",".join(CURRENT_VARIABLES)

# Metric name -> (UCUM unit, description), for every weather metric this producer knows.
WEATHER_METRIC_META: dict[str, tuple[str, str]] = {
    metric: (unit, desc) for metric, unit, desc, _ in CURRENT_VARIABLES.values()
}


def parse_current_weather(payload: dict) -> dict[str, float]:
    """Map an Open-Meteo ``current`` response to {metric_name: value}.

    The three original variables (temperature, humidity, wind speed) are required;
    a missing or null value raises, so the poll is retried/skipped like any other
    bad response. A missing or null value for one of the newer variables only
    drops that metric for this poll (with a warning), so the core readings are
    still stored.
    """
    current = payload["current"]
    readings: dict[str, float] = {}
    for var, (metric, _, _, required) in CURRENT_VARIABLES.items():
        value = current.get(var)
        if value is None:
            if required:
                raise KeyError(f"Open-Meteo current response is missing {var!r}")
            logger.warning("Open-Meteo current response has no %s; skipping %s this poll", var, metric)
            continue
        readings[metric] = float(value)
    return readings


def fetch_open_meteo(lat: float, lon: float, timeout: float = 8.0) -> dict[str, float]:
    resp = requests.get(
        OPEN_METEO_URL,
        params={
            "latitude": lat,
            "longitude": lon,
            "current": CURRENT_QUERY,
        },
        timeout=timeout,
    )
    resp.raise_for_status()
    return parse_current_weather(resp.json())


def fetch_open_meteo_with_retries(
    lat: float,
    lon: float,
    attempts: int | None = None,
    backoff_seconds: tuple[float, ...] = RETRY_BACKOFF_SECONDS,
    sleep=None,
) -> dict[str, float]:
    """Fetch current weather, retrying transient Open-Meteo failures with backoff.

    Raises the last error if every attempt fails, or immediately for errors that
    are not transient (for example HTTP 4xx other than 429, or a malformed body).
    """
    if sleep is None:
        sleep = time.sleep
    total = attempts if attempts is not None else fetch_retries()
    total = max(1, total)
    last_exc: BaseException | None = None
    for attempt in range(1, total + 1):
        try:
            return fetch_open_meteo(lat, lon)
        except Exception as exc:
            last_exc = exc
            if not is_transient_error(exc) or attempt == total:
                raise
            delay = backoff_seconds[min(attempt - 1, len(backoff_seconds) - 1)]
            logger.warning(
                "Open-Meteo request failed (%s); retrying in %.0fs (attempt %d of %d)",
                exc,
                delay,
                attempt,
                total,
            )
            sleep(delay)
    assert last_exc is not None
    raise last_exc


def collect_reading(
    lat: float, lon: float, site: str, ts: float, rng: random.Random, simulate: bool = False
) -> tuple[dict[str, float], str] | None:
    """Return (readings, source) for one poll, or None to skip emitting this poll."""
    if simulate:
        return simulate_weather(ts, rng), "simulated"
    try:
        return fetch_open_meteo_with_retries(lat, lon), "open-meteo"
    except Exception as exc:
        if allow_simulated_fallback():
            logger.warning(
                "Open-Meteo request failed (%s); falling back to simulated reading "
                "(WEATHER_ALLOW_SIMULATED_FALLBACK is enabled)",
                exc,
            )
            return simulate_weather(ts, rng), "simulated-fallback"
        logger.warning(
            "Open-Meteo request failed after retries (%s); skipping this poll for %s "
            "instead of emitting a simulated reading",
            exc,
            site,
        )
        return None


OPEN_METEO_HOURLY_URL = "https://historical-forecast-api.open-meteo.com/v1/forecast"

HOURLY_VARIABLES = {
    "temperature_2m": ("weather.temperature_c", "Cel", "Air temperature at 2 m"),
    "relative_humidity_2m": ("weather.humidity_pct", "%", "Relative humidity at 2 m"),
    "wind_speed_10m": ("weather.wind_speed_kmh", "km/h", "Wind speed at 10 m"),
    "wind_gusts_10m": ("weather.wind_gusts_kmh", "km/h", "Wind gusts at 10 m"),
    "precipitation": (
        "weather.precipitation_mm",
        "mm",
        "Precipitation (rain, showers, snow) summed over the preceding hour",
    ),
}
WEATHER_METRIC_META.update(
    {metric: (unit, desc) for metric, unit, desc in HOURLY_VARIABLES.values()}
)


def fetch_open_meteo_hourly(
    lat: float, lon: float, start_date: str, end_date: str, timeout: float = 60.0
) -> list[tuple[int, dict[str, float]]]:
    """Fetch hourly historical forecast weather from Open-Meteo (no API key).

    Returns [(unix_seconds, {metric_name: value}), ...] in UTC.
    """
    resp = requests.get(
        OPEN_METEO_HOURLY_URL,
        params={
            "latitude": lat,
            "longitude": lon,
            "hourly": ",".join(HOURLY_VARIABLES),
            "start_date": start_date,
            "end_date": end_date,
            "timezone": "UTC",
        },
        timeout=timeout,
    )
    resp.raise_for_status()
    hourly = resp.json()["hourly"]
    out: list[tuple[int, dict[str, float]]] = []
    for i, stamp in enumerate(hourly["time"]):
        ts = int(datetime.fromisoformat(stamp).replace(tzinfo=timezone.utc).timestamp())
        values = {}
        for var, (metric, _, _) in HOURLY_VARIABLES.items():
            v = hourly.get(var, [None] * len(hourly["time"]))[i]
            if v is not None:
                values[metric] = float(v)
        out.append((ts, values))
    return out


def backfill_weather_history(
    endpoint: str,
    lat: float,
    lon: float,
    site: str,
    start_ts: int,
    end_ts: int,
) -> int:
    """Send hourly weather for [start_ts, end_ts] via OTLP, plus interpolated values.

    Open-Meteo hourly values are placed on the hour. For alignment checks against
    minute-level network readings, linearly interpolated values are also emitted
    at each network reading timestamp inside the range, marked
    ``source=open-meteo-hourly-interpolated``.
    """
    start_date = datetime.fromtimestamp(start_ts, timezone.utc).strftime("%Y-%m-%d")
    end_date = datetime.fromtimestamp(end_ts, timezone.utc).strftime("%Y-%m-%d")
    hourly = fetch_open_meteo_hourly(lat, lon, start_date, end_date)
    base_attrs = {"device.id": f"weather-{site}", "site": site}
    points: list[GaugePoint] = []
    for ts, values in hourly:
        if not (start_ts - 3600 <= ts <= end_ts + 3600):
            continue
        for name, val in values.items():
            points.append(
                GaugePoint(
                    metric_name=name,
                    value=val,
                    timestamp_ns=ts * 1_000_000_000,
                    attributes={**base_attrs, "source": "open-meteo-hourly"},
                )
            )
    sent = send_otlp_metrics(
        endpoint=endpoint,
        service_name="weather-telemetry-producer",
        points=points,
    )
    logger.info(
        "Weather history: sent %d hourly Open-Meteo points for %s..%s (%s)",
        sent,
        start_date,
        end_date,
        site,
    )
    return sent


def interpolate_hourly(
    hourly: list[tuple[int, dict[str, float]]], ts: int
) -> dict[str, float]:
    """Linear interpolation of hourly values at ``ts`` (unix seconds)."""
    times = [h[0] for h in hourly]
    i = bisect.bisect_right(times, ts)
    if i == 0:
        return dict(hourly[0][1])
    if i >= len(hourly):
        return dict(hourly[-1][1])
    t0, v0 = hourly[i - 1]
    t1, v1 = hourly[i]
    frac = (ts - t0) / (t1 - t0) if t1 > t0 else 0.0
    return {
        k: v0[k] + frac * (v1[k] - v0[k])
        for k in v0
        if k in v1
    }


def simulate_weather(ts: float, rng: random.Random) -> dict[str, float]:
    diurnal = math.sin(2.0 * math.pi * (ts / 86400.0))
    return {
        "weather.temperature_c": round(24.0 + 5.0 * diurnal + rng.gauss(0, 0.3), 2),
        "weather.humidity_pct": round(68.0 - 12.0 * diurnal + rng.gauss(0, 1.0), 2),
        "weather.wind_speed_kmh": round(max(0.0, 11.0 + rng.gauss(0, 2.0)), 2),
    }


def align_weather_to_network(
    endpoint: str, lat: float, lon: float, site: str, start_ts: int, end_ts: int
) -> int:
    """Emit interpolated hourly weather at every stored network reading timestamp."""
    from detector.clickhouse_io import get_clickhouse_client

    client = get_clickhouse_client()
    stamps = [
        int(r[0])
        for r in client.query(
            "SELECT DISTINCT toUnixTimestamp(TimeUnix) FROM otel.otel_metrics_gauge "
            "WHERE startsWith(MetricName, 'network.device.') "
            "AND toUnixTimestamp(TimeUnix) BETWEEN %(s)s AND %(e)s ORDER BY 1",
            parameters={"s": start_ts, "e": end_ts},
        ).result_rows
    ]
    start_date = datetime.fromtimestamp(start_ts, timezone.utc).strftime("%Y-%m-%d")
    end_date = datetime.fromtimestamp(end_ts, timezone.utc).strftime("%Y-%m-%d")
    hourly = fetch_open_meteo_hourly(lat, lon, start_date, end_date)
    points: list[GaugePoint] = []
    for ts in stamps:
        for name, val in interpolate_hourly(hourly, ts).items():
            points.append(
                GaugePoint(
                    metric_name=name,
                    value=round(val, 3),
                    timestamp_ns=ts * 1_000_000_000,
                    attributes={
                        "device.id": f"weather-{site}",
                        "site": site,
                        "source": "open-meteo-hourly-interpolated",
                    },
                )
            )
    sent = send_otlp_metrics(
        endpoint=endpoint, service_name="weather-telemetry-producer", points=points
    )
    logger.info("Weather alignment: sent %d interpolated points at %d network timestamps", sent, len(stamps))
    return sent


def main() -> None:
    parser = argparse.ArgumentParser(description="Optional Open-Meteo weather OTLP producer")
    parser.add_argument("--lat", type=float, default=float(os.getenv("WEATHER_LATITUDE", "28.0395")))
    parser.add_argument("--lon", type=float, default=float(os.getenv("WEATHER_LONGITUDE", "-81.9498")))
    parser.add_argument("--site", default=os.getenv("WEATHER_SITE_NAME", "lakeland-fl"))
    parser.add_argument(
        "--endpoint",
        default=os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://localhost:4318"),
    )
    parser.add_argument("--once", action="store_true", help="Emit a single reading and exit")
    parser.add_argument("--interval-seconds", type=int, default=300)
    parser.add_argument("--simulate", action="store_true", help="Use simulated values instead of HTTP")
    parser.add_argument(
        "--history-hours",
        type=float,
        default=0.0,
        help="Backfill this many hours of hourly Open-Meteo history, then exit",
    )
    parser.add_argument(
        "--align-to-network",
        action="store_true",
        help="With --history-hours, cover the time range of stored network readings",
    )
    args = parser.parse_args()

    if args.history_hours > 0 or args.align_to_network:
        end_ts = int(time.time())
        start_ts = end_ts - int(args.history_hours * 3600)
        if args.align_to_network:
            from detector.clickhouse_io import get_clickhouse_client

            client = get_clickhouse_client()
            row = client.query(
                "SELECT toUnixTimestamp(min(TimeUnix)), toUnixTimestamp(max(TimeUnix)) "
                "FROM otel.otel_metrics_gauge WHERE startsWith(MetricName, 'network.device.')"
            ).result_rows[0]
            start_ts, end_ts = int(row[0]), int(row[1])
        backfill_weather_history(args.endpoint, args.lat, args.lon, args.site, start_ts, end_ts)
        if args.align_to_network:
            align_weather_to_network(args.endpoint, args.lat, args.lon, args.site, start_ts, end_ts)
        return

    rng = random.Random(101)
    while True:
        ts = time.time()
        ts_ns = int(ts * 1_000_000_000)
        collected = collect_reading(
            args.lat, args.lon, args.site, ts, rng, simulate=args.simulate
        )
        if collected is None:
            if args.once:
                break
            time.sleep(args.interval_seconds)
            continue
        readings, source = collected

        attrs = {"device.id": f"weather-{args.site}", "site": args.site, "source": source}
        points = [
            GaugePoint(
                metric_name=name,
                value=val,
                timestamp_ns=ts_ns,
                attributes=attrs,
                unit=WEATHER_METRIC_META.get(name, ("", ""))[0],
                description=WEATHER_METRIC_META.get(name, ("", ""))[1],
            )
            for name, val in readings.items()
        ]
        sent = send_otlp_metrics(
            endpoint=args.endpoint,
            service_name="weather-telemetry-producer",
            points=points,
        )
        logger.info("Emitted %d weather points (%s): %s", sent, source, readings)
        if args.once:
            break
        time.sleep(args.interval_seconds)


if __name__ == "__main__":
    main()
