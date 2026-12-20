"""Optional weather telemetry producer using Open-Meteo (no API key required).

Polls current temperature, relative humidity, and wind speed for an outdoor
site (default: Lakeland, FL) and emits them via OTLP/HTTP to the OpenTelemetry
Collector. Useful as external environmental context / covariates for outdoor
network equipment. Falls back cleanly to simulated readings if --simulate is
passed or the network is unavailable.
"""

from __future__ import annotations

import argparse
import logging
import math
import os
import random
import time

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


def fetch_open_meteo(lat: float, lon: float, timeout: float = 8.0) -> dict[str, float]:
    resp = requests.get(
        OPEN_METEO_URL,
        params={
            "latitude": lat,
            "longitude": lon,
            "current": "temperature_2m,relative_humidity_2m,wind_speed_10m",
        },
        timeout=timeout,
    )
    resp.raise_for_status()
    current = resp.json()["current"]
    return {
        "weather.temperature_c": float(current["temperature_2m"]),
        "weather.humidity_pct": float(current["relative_humidity_2m"]),
        "weather.wind_speed_kmh": float(current["wind_speed_10m"]),
    }


def simulate_weather(ts: float, rng: random.Random) -> dict[str, float]:
    diurnal = math.sin(2.0 * math.pi * (ts / 86400.0))
    return {
        "weather.temperature_c": round(24.0 + 5.0 * diurnal + rng.gauss(0, 0.3), 2),
        "weather.humidity_pct": round(68.0 - 12.0 * diurnal + rng.gauss(0, 1.0), 2),
        "weather.wind_speed_kmh": round(max(0.0, 11.0 + rng.gauss(0, 2.0)), 2),
    }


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
    args = parser.parse_args()

    rng = random.Random(101)
    while True:
        ts = time.time()
        ts_ns = int(ts * 1_000_000_000)
        try:
            readings = (
                simulate_weather(ts, rng)
                if args.simulate
                else fetch_open_meteo(args.lat, args.lon)
            )
            source = "simulated" if args.simulate else "open-meteo"
        except Exception as exc:
            logger.warning("Open-Meteo request failed (%s); falling back to simulated reading", exc)
            readings = simulate_weather(ts, rng)
            source = "simulated-fallback"

        attrs = {"device.id": f"weather-{args.site}", "site": args.site, "source": source}
        points = [
            GaugePoint(
                metric_name=name,
                value=val,
                timestamp_ns=ts_ns,
                attributes=attrs,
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
