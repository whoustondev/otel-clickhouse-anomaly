"""Optional zero-shot foundation-model adapters (Apache 2.0 licensed models).

- ChronosForecaster: Amazon Chronos-Bolt / Chronos-T5 (Apache 2.0).
- TimesFM25Forecaster: Google TimesFM 2.5 (Apache 2.0).

License note:
  TimesFM 3.0 weights are distributed under a non-commercial / non-production
  license. This project intentionally targets Chronos (Apache 2.0) and
  TimesFM 2.5 (Apache 2.0) for commercially usable foundation-model paths,
  with StatisticalForecaster as the zero-weight default.
"""

from __future__ import annotations

import os
from typing import Any

import numpy as np

from detector.models.base import (
    AnomalyRecord,
    BaseForecaster,
    ForecastRecord,
    SeriesPoint,
)
from detector.models.statistical import classify_severity


class ChronosForecaster(BaseForecaster):
    """Zero-shot quantile forecaster using Amazon Chronos (Apache 2.0)."""

    name = "chronos-bolt-tiny"

    def __init__(
        self,
        model_id: str | None = None,
        context_length: int = 64,
        horizon: int = 16,
        z_threshold: float = 3.5,
    ) -> None:
        self.model_id = model_id or os.getenv("CHRONOS_MODEL_ID", "amazon/chronos-bolt-tiny")
        self.context_length = context_length
        self.horizon = horizon
        self.z_threshold = z_threshold
        self._pipeline: Any = None

    def _load(self) -> Any:
        if self._pipeline is not None:
            return self._pipeline
        try:
            import torch
            from chronos import BaseChronosPipeline
        except ImportError as exc:
            raise RuntimeError(
                "Chronos dependencies are not installed. "
                "Install optional ML requirements with: pip install -r requirements-ml.txt"
            ) from exc

        self._pipeline = BaseChronosPipeline.from_pretrained(
            self.model_id,
            device_map="cpu",
            torch_dtype=torch.float32,
        )
        return self._pipeline

    def evaluate(
        self,
        device_id: str,
        site: str,
        metric_name: str,
        points: list[SeriesPoint],
    ) -> tuple[list[ForecastRecord], list[AnomalyRecord]]:
        if len(points) < self.context_length + 1:
            return [], []

        import torch

        pipeline = self._load()
        values = np.array([p.value for p in points], dtype=np.float32)

        forecasts: list[ForecastRecord] = []
        anomalies: list[AnomalyRecord] = []

        # Rolling forecast blocks across the series after initial context
        idx = self.context_length
        while idx < len(points):
            ctx = torch.tensor(values[max(0, idx - self.context_length) : idx], dtype=torch.float32)
            steps = min(self.horizon, len(points) - idx)
            quantiles, _ = pipeline.predict_quantiles(
                context=ctx,
                prediction_length=steps,
                quantile_levels=[0.05, 0.5, 0.95],
            )
            q_arr = quantiles[0].detach().cpu().numpy()  # shape: (steps, 3)

            for offset in range(steps):
                pt = points[idx + offset]
                low = max(0.0, float(q_arr[offset, 0]))
                med = float(q_arr[offset, 1])
                high = float(q_arr[offset, 2])
                half_band = max((high - low) / 2.0, 1e-3)
                score = abs(pt.value - med) / (half_band / 1.96)

                forecasts.append(
                    ForecastRecord(
                        ts=pt.ts,
                        device_id=device_id,
                        site=site,
                        metric_name=metric_name,
                        actual=pt.value,
                        predicted=round(med, 4),
                        lower_bound=round(low, 4),
                        upper_bound=round(high, 4),
                        model_name=self.name,
                    )
                )

                if pt.value < low or pt.value > high:
                    if score >= self.z_threshold:
                        anomalies.append(
                            AnomalyRecord(
                                detected_at=pt.ts,
                                device_id=device_id,
                                site=site,
                                metric_name=metric_name,
                                actual=round(pt.value, 4),
                                predicted=round(med, 4),
                                lower_bound=round(low, 4),
                                upper_bound=round(high, 4),
                                score=round(float(score), 3),
                                severity=classify_severity(score),
                                direction="above" if pt.value >= med else "below",
                                model_name=self.name,
                                details=f"Chronos p05-p95 band breach (score={score:.2f})",
                            )
                        )
            idx += steps

        return forecasts, anomalies


class TimesFM25Forecaster(BaseForecaster):
    """Adapter for Google TimesFM 2.5 (Apache 2.0).

    Requires installing the optional TimesFM 2.5 package. TimesFM 3.0 weights are
    non-commercial / non-production and are intentionally not configured here.
    """

    name = "timesfm-2.5"

    def __init__(self, z_threshold: float = 3.5) -> None:
        self.z_threshold = z_threshold

    def evaluate(
        self,
        device_id: str,
        site: str,
        metric_name: str,
        points: list[SeriesPoint],
    ) -> tuple[list[ForecastRecord], list[AnomalyRecord]]:
        try:
            import timesfm  # type: ignore[import-not-found]
        except ImportError as exc:
            raise RuntimeError(
                "TimesFM 2.5 is not installed. Follow https://github.com/google-research/timesfm "
                "(Apache 2.0 2.5 release) or use FORECAST_MODEL=statistical / FORECAST_MODEL=chronos."
            ) from exc

        raise RuntimeError(
            f"TimesFM package detected ({getattr(timesfm, '__version__', 'unknown')}), "
            "configure TIMESFM_CHECKPOINT for your local 2.5 checkpoint path before running."
        )
