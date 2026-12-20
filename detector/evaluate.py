"""Measure detection quality against the anomalies injected by the producer.

The network producer emits a ground-truth label metric,
``labels.network.anomaly_injected``, with value 1 when it injected an anomaly
into a reading and 0 otherwise (attribute ``target.metric`` names the reading).

For data generated before labels existed, the labels can be reconstructed from
the producer's fixed backfill schedule (``--labels schedule``).

For each model, a reading counts as detected when ``otel.anomalies`` has a row
for the same device, metric, minute, and model. Only minutes that the model
actually scored (present in ``otel.forecasts``) are evaluated, so the warm-up
period each model skips is not counted. Precision, recall, F1, and the
false-positive rate are computed per model, overall and per device/metric.

Usage:
  python -m detector.evaluate --models statistical-robust-zscore,chronos-bolt-tiny,timesfm-2.5
"""

from __future__ import annotations

import argparse
import json
import logging
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

from dotenv import load_dotenv

from detector.clickhouse_io import get_clickhouse_client
from detector.schema import ensure_schema

load_dotenv()
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [evaluate] %(message)s")
logger = logging.getLogger(__name__)

LABEL_METRIC = "labels.network.anomaly_injected"

# Fixed injection windows of producer.network_producer.generate_backfill_points,
# expressed as minutes before the end of the backfill (inclusive ranges).
BACKFILL_SCHEDULE: list[tuple[str, float, float, tuple[str, ...]]] = [
    ("core-rtr-01", 85.0, 94.0, ("latency_ms", "packet_loss_pct", "interface_errors")),
    ("wan-gw-03", 32.0, 39.0, ("latency_ms", "packet_loss_pct")),
    ("edge-sw-02", 148.0, 152.0, ("interface_errors",)),
    ("dc-fw-04", 208.0, 212.0, ("latency_ms",)),
    ("core-rtr-01", 4.0, 7.0, ("latency_ms", "packet_loss_pct")),
]

Key = tuple[str, str, datetime]


def _minute(ts: datetime) -> datetime:
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    return ts.astimezone(timezone.utc).replace(second=0, microsecond=0)


def _short(metric: str) -> str:
    return metric.split(".")[-1]


@dataclass
class Counts:
    model_name: str
    device_id: str
    metric_name: str
    points_evaluated: int = 0
    injected_points: int = 0
    detected_points: int = 0
    true_positives: int = 0
    false_positives: int = 0
    false_negatives: int = 0
    true_negatives: int = 0
    precision: float = 0.0
    recall: float = 0.0
    f1: float = 0.0
    false_positive_rate: float = 0.0
    label_source: str = ""
    scope: str = "model"

    def finish(self) -> "Counts":
        tp, fp, fn = self.true_positives, self.false_positives, self.false_negatives
        self.precision = tp / (tp + fp) if tp + fp else 0.0
        self.recall = tp / (tp + fn) if tp + fn else 0.0
        self.f1 = (
            2 * self.precision * self.recall / (self.precision + self.recall)
            if self.precision + self.recall
            else 0.0
        )
        negatives = fp + self.true_negatives
        self.false_positive_rate = fp / negatives if negatives else 0.0
        for name in ("precision", "recall", "f1", "false_positive_rate"):
            setattr(self, name, round(getattr(self, name), 4))
        return self


def load_labels_from_metric(client: Any, lookback_minutes: int) -> dict[Key, bool]:
    rows = client.query(
        """
        SELECT Attributes['device.id'], Attributes['target.metric'],
               toStartOfMinute(TimeUnix), max(Value)
        FROM otel.otel_metrics_gauge
        WHERE MetricName IN (%(label)s, %(reconstructed)s)
          AND TimeUnix >= now() - INTERVAL %(lookback)s MINUTE
        GROUP BY 1, 2, 3
        """,
        parameters={
            "label": LABEL_METRIC,
            "reconstructed": LABEL_METRIC + ".reconstructed",
            "lookback": lookback_minutes,
        },
    ).result_rows
    return {(str(d), str(m), _minute(ts)): float(v) >= 0.5 for d, m, ts, v in rows}


def reconstruct_labels_from_schedule(client: Any, lookback_minutes: int) -> dict[Key, bool]:
    """Rebuild backfill labels for data produced before the producer emitted labels.

    Assumes the window contains one backfill run (optionally followed by nothing
    else). The backfill end is the latest network reading in the window.
    """
    rows = client.query(
        """
        SELECT Attributes['device.id'], MetricName, TimeUnix
        FROM otel.otel_metrics_gauge
        WHERE startsWith(MetricName, 'network.device.')
          AND TimeUnix >= now() - INTERVAL %(lookback)s MINUTE
        """,
        parameters={"lookback": lookback_minutes},
    ).result_rows
    if not rows:
        return {}

    def aware(ts: datetime) -> datetime:
        return ts.replace(tzinfo=timezone.utc) if ts.tzinfo is None else ts

    end = max(aware(r[2]) for r in rows)
    labels: dict[Key, bool] = {}
    for device, metric, ts in rows:
        minutes_ago = (end - aware(ts)).total_seconds() / 60.0
        injected = any(
            device == d
            and lo <= minutes_ago <= hi
            and _short(metric) in metrics
            for d, lo, hi, metrics in BACKFILL_SCHEDULE
        )
        labels[(str(device), str(metric), _minute(ts))] = injected
    return labels


def score_model(
    model_name: str,
    labels: dict[Key, bool],
    scored: set[Key],
    detected: set[Key],
    label_source: str,
) -> list[Counts]:
    per_series: dict[tuple[str, str], Counts] = {}
    overall = Counts(model_name, "__all__", "__all__", label_source=label_source)
    for key in sorted(scored):
        if key not in labels:
            continue
        device, metric, _ = key
        c = per_series.setdefault(
            (device, metric), Counts(model_name, device, metric, label_source=label_source)
        )
        injected = labels[key]
        flagged = key in detected
        for target in (c, overall):
            target.points_evaluated += 1
            target.injected_points += int(injected)
            target.detected_points += int(flagged)
            if injected and flagged:
                target.true_positives += 1
            elif injected and not flagged:
                target.false_negatives += 1
            elif flagged:
                target.false_positives += 1
            else:
                target.true_negatives += 1
    return [overall.finish()] + [c.finish() for _, c in sorted(per_series.items())]


def evaluate_models(
    models: list[str] | None = None,
    lookback_minutes: int = 1440,
    label_mode: str = "auto",
    write: bool = True,
) -> dict[str, Any]:
    client = get_clickhouse_client()
    ensure_schema(client)

    labels: dict[Key, bool] = {}
    label_source = "producer-labels"
    if label_mode in ("auto", "metric"):
        labels = load_labels_from_metric(client, lookback_minutes)
        if labels:
            kinds = {
                str(r[0])
                for r in client.query(
                    "SELECT DISTINCT MetricName FROM otel.otel_metrics_gauge "
                    "WHERE startsWith(MetricName, %(label)s)",
                    parameters={"label": LABEL_METRIC},
                ).result_rows
            }
            if kinds == {LABEL_METRIC + ".reconstructed"}:
                label_source = "reconstructed-labels-metric"
    if not labels and label_mode in ("auto", "schedule"):
        labels = reconstruct_labels_from_schedule(client, lookback_minutes)
        label_source = "reconstructed-backfill-schedule"
    if not labels:
        raise RuntimeError("No ground-truth labels found in the lookback window.")

    if not models:
        models = [
            str(r[0])
            for r in client.query(
                "SELECT DISTINCT model_name FROM otel.forecasts "
                "WHERE ts >= now() - INTERVAL %(l)s MINUTE ORDER BY model_name",
                parameters={"l": lookback_minutes},
            ).result_rows
        ]

    report: dict[str, Any] = {
        "label_source": label_source,
        "labeled_points": len(labels),
        "injected_labeled_points": sum(labels.values()),
        "models": {},
    }
    all_rows: list[Counts] = []
    scored_by_model: dict[str, set[Key]] = {}
    detected_by_model: dict[str, set[Key]] = {}
    for model in models:
        scored_by_model[model] = {
            (str(d), str(m), _minute(ts))
            for d, m, ts in client.query(
                "SELECT device_id, metric_name, ts FROM otel.forecasts FINAL "
                "WHERE model_name = %(m)s AND ts >= now() - INTERVAL %(l)s MINUTE",
                parameters={"m": model, "l": lookback_minutes},
            ).result_rows
        }
        detected_by_model[model] = {
            (str(d), str(m), _minute(ts))
            for d, m, ts in client.query(
                "SELECT device_id, metric_name, detected_at FROM otel.anomalies FINAL "
                "WHERE model_name = %(m)s AND detected_at >= now() - INTERVAL %(l)s MINUTE",
                parameters={"m": model, "l": lookback_minutes},
            ).result_rows
        }
        scored = scored_by_model[model]
        detected = detected_by_model[model]
        rows = score_model(model, labels, scored, detected, label_source)
        all_rows.extend(rows)
        report["models"][model] = {
            "overall": asdict(rows[0]),
            "per_series": [asdict(r) for r in rows[1:]],
            "missed_injected": sorted(
                f"{d} {m} {ts:%Y-%m-%d %H:%M}"
                for (d, m, ts) in scored
                if labels.get((d, m, ts)) and (d, m, ts) not in detected
            ),
            "false_alarms": sorted(
                f"{d} {m} {ts:%Y-%m-%d %H:%M}"
                for (d, m, ts) in scored
                if (d, m, ts) in labels and not labels[(d, m, ts)] and (d, m, ts) in detected
            ),
        }

    # Common window: only readings that every evaluated model scored. Models skip
    # different warm-up periods (statistical: 0 points, Chronos/TimesFM: 64 points
    # of context per series), so this is the like-for-like comparison.
    if len(models) > 1:
        common = set.intersection(*(scored_by_model[m] for m in models))
        report["common_window"] = {}
        for model in models:
            rows = score_model(model, labels, common, detected_by_model[model], label_source)
            for r in rows:
                r.scope = "common"
            all_rows.extend(rows)
            report["common_window"][model] = asdict(rows[0])

    if write and all_rows:
        cols = list(asdict(all_rows[0]).keys())
        client.insert(
            "model_evaluation",
            [[getattr(r, c) for c in cols] for r in all_rows],
            column_names=cols,
        )
    return report


def format_table(report: dict[str, Any]) -> str:
    lines = [
        f"Label source: {report['label_source']} "
        f"({report['injected_labeled_points']} injected of {report['labeled_points']} labeled readings)",
        "",
        f"{'model':<28}{'points':>8}{'injected':>10}{'TP':>6}{'FP':>6}{'FN':>6}{'TN':>7}"
        f"{'precision':>11}{'recall':>9}{'F1':>8}{'FPR':>8}",
    ]
    for model, data in report["models"].items():
        o = data["overall"]
        lines.append(
            f"{model:<28}{o['points_evaluated']:>8}{o['injected_points']:>10}"
            f"{o['true_positives']:>6}{o['false_positives']:>6}{o['false_negatives']:>6}"
            f"{o['true_negatives']:>7}{o['precision']:>11.3f}{o['recall']:>9.3f}"
            f"{o['f1']:>8.3f}{o['false_positive_rate']:>8.4f}"
        )
    if report.get("common_window"):
        lines += ["", "Common window (readings scored by every model):", ""] + [
            f"{model:<28}{o['points_evaluated']:>8}{o['injected_points']:>10}"
            f"{o['true_positives']:>6}{o['false_positives']:>6}{o['false_negatives']:>6}"
            f"{o['true_negatives']:>7}{o['precision']:>11.3f}{o['recall']:>9.3f}"
            f"{o['f1']:>8.3f}{o['false_positive_rate']:>8.4f}"
            for model, o in report["common_window"].items()
        ]
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(description="Evaluate detection quality against injected anomalies")
    parser.add_argument("--models", default="", help="Comma-separated model_name values (default: all)")
    parser.add_argument("--lookback-minutes", type=int, default=1440)
    parser.add_argument("--labels", choices=["auto", "metric", "schedule"], default="auto")
    parser.add_argument("--no-write", action="store_true", help="Do not write otel.model_evaluation")
    parser.add_argument("--json", action="store_true", help="Print the full JSON report")
    args = parser.parse_args()
    models = [m.strip() for m in args.models.split(",") if m.strip()] or None
    report = evaluate_models(models, args.lookback_minutes, args.labels, write=not args.no_write)
    print(json.dumps(report, indent=2) if args.json else format_table(report))


if __name__ == "__main__":
    main()
