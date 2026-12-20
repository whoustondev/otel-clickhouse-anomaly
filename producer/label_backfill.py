"""Write reconstructed ground-truth labels for network data generated before labels existed.

Earlier versions of the network producer did not record which readings had an
injected anomaly. For a backfill produced by ``generate_backfill_points`` the
injected windows are fixed relative to the end of the backfill, so the labels
can be rebuilt and stored as ``labels.network.anomaly_injected.reconstructed``.

Usage:
  python -m producer.label_backfill --endpoint http://localhost:4318
"""

from __future__ import annotations

import argparse
import logging
import os
from datetime import datetime, timezone

from dotenv import load_dotenv

from detector.clickhouse_io import get_clickhouse_client
from detector.evaluate import BACKFILL_SCHEDULE
from producer.otlp_client import GaugePoint, send_otlp_metrics

load_dotenv()
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [label-backfill] %(message)s")
logger = logging.getLogger(__name__)

RECONSTRUCTED_LABEL_METRIC = "labels.network.anomaly_injected.reconstructed"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--endpoint", default=os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://localhost:4318")
    )
    args = parser.parse_args()
    client = get_clickhouse_client()
    rows = client.query(
        "SELECT Attributes['device.id'], Attributes['site'], MetricName, TimeUnix "
        "FROM otel.otel_metrics_gauge WHERE startsWith(MetricName, 'network.device.')"
    ).result_rows
    if not rows:
        logger.warning("No network readings found")
        return

    def aware(ts: datetime) -> datetime:
        return ts.replace(tzinfo=timezone.utc) if ts.tzinfo is None else ts

    end = max(aware(r[3]) for r in rows)
    points = []
    injected = 0
    for device, site, metric, ts in rows:
        minutes_ago = (end - aware(ts)).total_seconds() / 60.0
        flag = any(
            device == d and lo <= minutes_ago <= hi and metric.split(".")[-1] in metrics
            for d, lo, hi, metrics in BACKFILL_SCHEDULE
        )
        injected += int(flag)
        points.append(
            GaugePoint(
                metric_name=RECONSTRUCTED_LABEL_METRIC,
                value=1.0 if flag else 0.0,
                timestamp_ns=int(aware(ts).timestamp() * 1_000_000_000),
                attributes={"device.id": str(device), "site": str(site), "target.metric": str(metric)},
            )
        )
    sent = send_otlp_metrics(args.endpoint, "network-telemetry-producer", points)
    logger.info(
        "Sent %d reconstructed labels (%d injected), backfill end %s",
        sent,
        injected,
        end.isoformat(),
    )


if __name__ == "__main__":
    main()
