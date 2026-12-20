"""Robust statistical baseline forecaster & anomaly detector.

Uses a lagged rolling median + MAD (Median Absolute Deviation) estimator so
that sudden spikes do not contaminate their own expected baseline, with a
seasonal-aware fallback scale so flat/low-noise metrics still produce clean
prediction bands without requiring a heavy foundation model download.
"""

from __future__ import annotations

import numpy as np

from detector.models.base import (
    AnomalyRecord,
    BaseForecaster,
    ForecastRecord,
    SeriesPoint,
)

# Scale factor aligning MAD with standard deviation for a normal distribution
MAD_TO_SIGMA = 1.4826


def classify_severity(score: float) -> str:
    if score >= 8.0:
        return "critical"
    if score >= 5.5:
        return "high"
    return "medium"


class StatisticalForecaster(BaseForecaster):
    name = "statistical-robust-zscore"

    def __init__(
        self,
        window_size: int = 30,
        min_history: int = 12,
        z_threshold: float = 3.5,
    ) -> None:
        self.window_size = window_size
        self.min_history = min_history
        self.z_threshold = z_threshold

    def evaluate(
        self,
        device_id: str,
        site: str,
        metric_name: str,
        points: list[SeriesPoint],
    ) -> tuple[list[ForecastRecord], list[AnomalyRecord]]:
        if len(points) < self.min_history:
            return [], []

        values = np.array([p.value for p in points], dtype=np.float64)
        global_median = float(np.median(values))
        global_mad = float(np.median(np.abs(values - global_median))) * MAD_TO_SIGMA
        # Floor prevents division-by-zero on near-constant series
        scale_floor = max(global_mad * 0.35, abs(global_median) * 0.01, 1e-3)

        forecasts: list[ForecastRecord] = []
        anomalies: list[AnomalyRecord] = []

        # Track clean (non-anomalous) history so sustained multi-minute incidents
        # do not drag the rolling baseline up and mask the rest of the outage.
        clean_history: list[float] = list(values[: self.min_history])

        for idx in range(len(points)):
            pt = points[idx]
            if idx < self.min_history:
                predicted = global_median
                sigma = max(global_mad, scale_floor)
                lower = max(0.0, predicted - self.z_threshold * sigma)
                upper = predicted + self.z_threshold * sigma
                forecasts.append(
                    ForecastRecord(
                        ts=pt.ts,
                        device_id=device_id,
                        site=site,
                        metric_name=metric_name,
                        actual=pt.value,
                        predicted=round(predicted, 4),
                        lower_bound=round(lower, 4),
                        upper_bound=round(upper, 4),
                        model_name=self.name,
                    )
                )
                continue

            hist = np.array(clean_history[-self.window_size :], dtype=np.float64)
            predicted = float(np.median(hist))
            local_sigma = float(np.median(np.abs(hist - predicted))) * MAD_TO_SIGMA
            sigma = max(local_sigma, scale_floor)

            lower = max(0.0, predicted - self.z_threshold * sigma)
            upper = predicted + self.z_threshold * sigma
            score = abs(pt.value - predicted) / sigma

            forecasts.append(
                ForecastRecord(
                    ts=pt.ts,
                    device_id=device_id,
                    site=site,
                    metric_name=metric_name,
                    actual=pt.value,
                    predicted=round(predicted, 4),
                    lower_bound=round(lower, 4),
                    upper_bound=round(upper, 4),
                    model_name=self.name,
                )
            )

            if score >= self.z_threshold:
                direction = "above" if pt.value >= predicted else "below"
                severity = classify_severity(score)
                anomalies.append(
                    AnomalyRecord(
                        detected_at=pt.ts,
                        device_id=device_id,
                        site=site,
                        metric_name=metric_name,
                        actual=round(pt.value, 4),
                        predicted=round(predicted, 4),
                        lower_bound=round(lower, 4),
                        upper_bound=round(upper, 4),
                        score=round(float(score), 3),
                        severity=severity,
                        direction=direction,
                        model_name=self.name,
                        details=(
                            f"actual={pt.value:.3f} outside [{lower:.3f}, {upper:.3f}] "
                            f"(robust z={score:.2f})"
                        ),
                    )
                )
            else:
                clean_history.append(pt.value)

        return forecasts, anomalies
