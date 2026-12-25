"""CLI / worker entrypoint that runs forecasting, anomaly scoring, and correlation."""

from __future__ import annotations

import argparse
import logging
import os
import time
from dataclasses import asdict, dataclass

from dotenv import load_dotenv

from detector.clickhouse_io import (
    fetch_metric_series,
    fetch_weather_series,
    get_clickhouse_client,
    write_anomalies,
    write_forecasts,
    write_incidents,
)
from detector.correlator import detect_correlated_incidents
from detector.models import build_forecaster
from detector.schema import ensure_schema

load_dotenv()
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [detector] %(message)s",
)
logger = logging.getLogger(__name__)


def weather_scoring_enabled() -> bool:
    """Score weather.* series too unless DETECTOR_SCORE_WEATHER is false/0/no/off."""
    return os.getenv("DETECTOR_SCORE_WEATHER", "true").strip().lower() not in {
        "false",
        "0",
        "no",
        "off",
    }


@dataclass
class DetectionSummary:
    model_name: str
    series_evaluated: int
    forecasts_written: int
    anomalies_detected: int
    correlated_incidents: int


def run_detection_pass(
    model_name: str | None = None,
    lookback_minutes: int | None = None,
    z_threshold: float | None = None,
    correlation_window_seconds: int | None = None,
) -> DetectionSummary:
    model = model_name or os.getenv("FORECAST_MODEL", "statistical")
    lookback = lookback_minutes or int(os.getenv("DETECTOR_LOOKBACK_MINUTES", "360"))
    threshold = z_threshold or float(os.getenv("DETECTOR_Z_THRESHOLD", "3.5"))
    corr_win = correlation_window_seconds or int(
        os.getenv("DETECTOR_CORRELATION_WINDOW_SECONDS", "300")
    )

    forecaster = build_forecaster(model, z_threshold=threshold)
    client = get_clickhouse_client()
    ensure_schema(client)

    series_map = fetch_metric_series(client, lookback_minutes=lookback)
    if weather_scoring_enabled():
        weather_map = fetch_weather_series(client, lookback_minutes=lookback)
        overlap = set(series_map) & set(weather_map)
        if overlap:
            logger.warning("Skipping weather series that share a key with network series: %s", sorted(overlap))
        for key, points in weather_map.items():
            series_map.setdefault(key, points)
    all_forecasts = []
    all_anomalies = []

    evaluate_many = getattr(forecaster, "evaluate_many", None)
    if evaluate_many is not None:
        # Foundation models batch their forecasts across series.
        for forecasts, anomalies in evaluate_many(series_map).values():
            all_forecasts.extend(forecasts)
            all_anomalies.extend(anomalies)
    else:
        for (device_id, site, metric_name), points in sorted(series_map.items()):
            forecasts, anomalies = forecaster.evaluate(device_id, site, metric_name, points)
            all_forecasts.extend(forecasts)
            all_anomalies.extend(anomalies)

    # Replace this model's earlier incidents in the window so re-runs and changed
    # summaries do not leave stale incidents behind.
    if series_map:
        window_start = min(p.ts for pts in series_map.values() for p in pts)
        client.command(
            "ALTER TABLE otel.correlated_incidents DELETE "
            "WHERE model_name = %(m)s AND window_start >= %(start)s",
            parameters={"m": forecaster.name, "start": window_start},
            settings={"mutations_sync": 1},
        )

    incidents = detect_correlated_incidents(all_anomalies, window_seconds=corr_win)

    n_forecasts = write_forecasts(client, all_forecasts)
    n_anomalies = write_anomalies(client, all_anomalies)
    n_incidents = write_incidents(client, incidents)

    summary = DetectionSummary(
        model_name=forecaster.name,
        series_evaluated=len(series_map),
        forecasts_written=n_forecasts,
        anomalies_detected=n_anomalies,
        correlated_incidents=n_incidents,
    )
    logger.info("Detection pass complete: %s", asdict(summary))
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description="ClickHouse OTel anomaly detection runner")
    parser.add_argument("--once", action="store_true", help="Run a single detection pass and exit")
    parser.add_argument(
        "--interval-seconds",
        type=int,
        default=int(os.getenv("DETECTOR_INTERVAL_SECONDS", "60")),
    )
    parser.add_argument("--model", default=os.getenv("FORECAST_MODEL", "statistical"))
    parser.add_argument(
        "--lookback-minutes",
        type=int,
        default=int(os.getenv("DETECTOR_LOOKBACK_MINUTES", "360")),
    )
    parser.add_argument(
        "--z-threshold",
        type=float,
        default=float(os.getenv("DETECTOR_Z_THRESHOLD", "3.5")),
    )
    args = parser.parse_args()

    if args.once:
        run_detection_pass(
            model_name=args.model,
            lookback_minutes=args.lookback_minutes,
            z_threshold=args.z_threshold,
        )
        return

    logger.info(
        "Starting continuous detector loop (model=%s, interval=%ds)",
        args.model,
        args.interval_seconds,
    )
    while True:
        try:
            run_detection_pass(
                model_name=args.model,
                lookback_minutes=args.lookback_minutes,
                z_threshold=args.z_threshold,
            )
        except Exception:
            logger.exception("Detection pass failed; retrying on next interval")
        time.sleep(args.interval_seconds)


if __name__ == "__main__":
    main()
