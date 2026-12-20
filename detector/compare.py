"""Run several detection models on the same data and evaluate each one.

Usage:
  python -m detector.compare --models statistical,chronos,timesfm25 --lookback-minutes 1440

Each model writes its forecasts, anomalies, and correlated incidents with its own
``model_name``, so Grafana can show them side by side. Afterwards the models are
scored against the producer's injected-anomaly labels.
"""

from __future__ import annotations

import argparse
import json
import time
from dataclasses import asdict

from detector.evaluate import evaluate_models, format_table
from detector.runner import run_detection_pass


def main() -> None:
    parser = argparse.ArgumentParser(description="Compare anomaly detection models")
    parser.add_argument("--models", default="statistical,chronos,timesfm25")
    parser.add_argument("--lookback-minutes", type=int, default=1440)
    parser.add_argument("--labels", choices=["auto", "metric", "schedule"], default="auto")
    parser.add_argument("--skip-detection", action="store_true")
    parser.add_argument("--json-out", default="")
    args = parser.parse_args()

    runs = []
    if not args.skip_detection:
        for model in [m.strip() for m in args.models.split(",") if m.strip()]:
            t0 = time.time()
            summary = run_detection_pass(model_name=model, lookback_minutes=args.lookback_minutes)
            runs.append({**asdict(summary), "seconds": round(time.time() - t0, 1)})
            print(json.dumps(runs[-1]))

    report = evaluate_models(None, args.lookback_minutes, args.labels, write=True)
    report["runs"] = runs
    print()
    print(format_table(report))
    if args.json_out:
        with open(args.json_out, "w", encoding="utf-8") as fh:
            json.dump(report, fh, indent=2)


if __name__ == "__main__":
    main()
