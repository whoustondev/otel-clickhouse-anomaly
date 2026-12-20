"""Optional zero-shot foundation-model adapters (Apache 2.0 licensed models).

- ChronosForecaster: Amazon Chronos-Bolt (Apache 2.0).
- TimesFM25Forecaster: Google TimesFM 2.5 (Apache 2.0).

Both adapters use the same rolling-origin evaluation:

1. Start after ``context_length`` points of history.
2. Forecast the next ``horizon`` points from the history *before* them, so a
   point is never part of the context used to predict it.
3. Flag a point when it falls outside the model's forecast band and the
   deviation score is at least ``z_threshold``.

By default the context excludes points that the same model already flagged, so
a sustained incident does not widen its own forecast band (the same idea as the
clean history in StatisticalForecaster).

Quantile bands: Chronos-Bolt and TimesFM 2.5 both publish the 0.1 ... 0.9
quantiles, so the default band is p10-p90 for both. The deviation score is the
distance from the median divided by the band half-width scaled to a
normal-equivalent sigma (half-width / z_0.9, where z_0.9 = 1.2816).

License note:
  TimesFM 3.0 weights are distributed under a non-commercial / non-production
  license. This project intentionally targets Chronos (Apache 2.0) and
  TimesFM 2.5 (Apache 2.0) for commercially usable foundation-model paths,
  with StatisticalForecaster as the zero-weight default.
"""

from __future__ import annotations

import logging
import math
import os
from typing import Any, Callable

import numpy as np

from detector.models.base import (
    AnomalyRecord,
    BaseForecaster,
    ForecastRecord,
    SeriesPoint,
)
from detector.models.statistical import classify_severity

logger = logging.getLogger(__name__)

# z value for the 0.9 quantile of the standard normal distribution
Z_P90 = 1.2815515655446004

# forecast function: list of contexts -> (lower, median, upper) arrays of shape (n, steps)BatchForecastFn = Callable[[list[np.ndarray], int], tuple[np.ndarray, np.ndarray, np.ndarray]]


class RollingQuantileForecaster(BaseForecaster):
    """Shared rolling-origin evaluation for quantile forecasting models."""

    name = "rolling-quantile"
    band_label = "p10-p90"

    def __init__(
        self,
        context_length: int = 64,
        horizon: int = 16,
        z_threshold: float = 3.5,
        mask_anomalies: bool = True,
    ) -> None:
        self.context_length = context_length
        self.horizon = horizon
        self.z_threshold = z_threshold
        self.mask_anomalies = mask_anomalies

    def _forecast_batch(
        self, contexts: list[np.ndarray], steps: int
    ) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
        raise NotImplementedError

    def evaluate_many(
        self,
        series: dict[tuple[str, str, str], list[SeriesPoint]],
    ) -> dict[tuple[str, str, str], tuple[list[ForecastRecord], list[AnomalyRecord]]]:
        """Evaluate several series together, batching model calls across series."""
        results: dict[tuple[str, str, str], tuple[list[ForecastRecord], list[AnomalyRecord]]] = {}
        state: dict[tuple[str, str, str], dict[str, Any]] = {}
        for key, points in series.items():
            if len(points) < self.context_length + 1:
                results[key] = ([], [])
                continue
            state[key] = {
                "points": points,
                "values": np.array([p.value for p in points], dtype=np.float64),
                "clean": np.ones(len(points), dtype=bool),
                "idx": self.context_length,
                "forecasts": [],
                "anomalies": [],
            }

        while state:
            # Group series by the number of steps in their next block so one
            # batched model call serves every series at the same stage.
            groups: dict[int, list[tuple[str, str, str]]] = {}
            for key, st in state.items():
                steps = min(self.horizon, len(st["points"]) - st["idx"])
                groups.setdefault(steps, []).append(key)

            for steps, keys in groups.items():
                contexts = []
                for key in keys:
                    st = state[key]
                    idx = st["idx"]
                    hist_vals = st["values"][:idx]
                    if self.mask_anomalies:
                        hist_vals = hist_vals[st["clean"][:idx]]
                    contexts.append(hist_vals[-self.context_length :].astype(np.float32))
                lows, meds, highs = self._forecast_batch(contexts, steps)

                for row, key in enumerate(keys):
                    st = state[key]
                    device_id, site, metric_name = key
                    idx = st["idx"]
                    for offset in range(steps):
                        pt = st["points"][idx + offset]
                        low = max(0.0, float(lows[row, offset]))
                        med = float(meds[row, offset])
                        high = float(highs[row, offset])
                        if high < low:
                            low, high = high, low
                        half_band = max((high - low) / 2.0, 1e-3)
                        score = abs(pt.value - med) / (half_band / Z_P90)

                        st["forecasts"].append(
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

                        if (pt.value < low or pt.value > high) and score >= self.z_threshold:
                            st["clean"][idx + offset] = False
                            st["anomalies"].append(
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
                                    details=(
                                        f"{self.name} {self.band_label} band breach "
                                        f"(score={score:.2f})"
                                    ),
                                )
                            )
                    st["idx"] += steps
                    if st["idx"] >= len(st["points"]):
                        results[key] = (st["forecasts"], st["anomalies"])
                        del state[key]
        return results

    def evaluate(
        self,
        device_id: str,
        site: str,
        metric_name: str,
        points: list[SeriesPoint],
    ) -> tuple[list[ForecastRecord], list[AnomalyRecord]]:
        key = (device_id, site, metric_name)
        return self.evaluate_many({key: points})[key]


class ChronosForecaster(RollingQuantileForecaster):
    """Zero-shot quantile forecaster using Amazon Chronos-Bolt (Apache 2.0)."""

    name = "chronos-bolt-tiny"

    def __init__(
        self,
        model_id: str | None = None,
        context_length: int = 64,
        horizon: int = 16,
        z_threshold: float = 3.5,
        mask_anomalies: bool = True,
    ) -> None:
        super().__init__(context_length, horizon, z_threshold, mask_anomalies)
        self.model_id = model_id or os.getenv("CHRONOS_MODEL_ID", "amazon/chronos-bolt-tiny")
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

    def _forecast_batch(
        self, contexts: list[np.ndarray], steps: int
    ) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
        import torch

        pipeline = self._load()
        quantiles, _ = pipeline.predict_quantiles(
            inputs=[torch.tensor(c, dtype=torch.float32) for c in contexts],
            prediction_length=steps,
            quantile_levels=[0.1, 0.5, 0.9],
        )
        q = quantiles.detach().cpu().numpy()  # (n, steps, 3)
        return q[:, :, 0], q[:, :, 1], q[:, :, 2]


class TimesFM25Forecaster(RollingQuantileForecaster):
    """Zero-shot quantile forecaster using Google TimesFM 2.5 200M (Apache 2.0).

    Loads ``google/timesfm-2.5-200m-pytorch`` through the ``timesfm`` package
    (2.0.x). TimesFM 3.0 weights are non-commercial / non-production and are
    intentionally not used here.
    """

    name = "timesfm-2.5"
    DEFAULT_MODEL_ID = "google/timesfm-2.5-200m-pytorch"

    def __init__(
        self,
        model_id: str | None = None,
        context_length: int = 64,
        horizon: int = 16,
        z_threshold: float = 3.5,
        mask_anomalies: bool = True,
    ) -> None:
        super().__init__(context_length, horizon, z_threshold, mask_anomalies)
        self.model_id = model_id or os.getenv("TIMESFM_MODEL_ID", self.DEFAULT_MODEL_ID)
        if "2.5" not in self.model_id and "2p5" not in self.model_id:
            raise ValueError(
                f"TIMESFM_MODEL_ID={self.model_id!r} is not a TimesFM 2.5 checkpoint. "
                "Only TimesFM 2.5 (Apache 2.0) is supported; TimesFM 3.0 weights are "
                "licensed for non-commercial, non-production use."
            )
        self._model: Any = None

    def _load(self) -> Any:
        if self._model is not None:
            return self._model
        try:
            import timesfm
        except ImportError as exc:
            raise RuntimeError(
                "TimesFM 2.5 is not installed. Install it with: "
                "pip install -r requirements-ml.txt (installs timesfm[torch]==2.0.2), "
                "or use FORECAST_MODEL=statistical / FORECAST_MODEL=chronos."
            ) from exc
        if not hasattr(timesfm, "TimesFM_2p5_200M_torch"):
            raise RuntimeError(
                "The installed timesfm package does not provide TimesFM 2.5. "
                "Install timesfm[torch]==2.0.2 (timesfm 3.x targets TimesFM 3.0)."
            )

        model = timesfm.TimesFM_2p5_200M_torch.from_pretrained(
            self.model_id, torch_compile=False
        )
        model.compile(
            timesfm.ForecastConfig(
                max_context=max(self.context_length, 32),
                max_horizon=max(self.horizon, 1),
                normalize_inputs=True,
                use_continuous_quantile_head=True,
                force_flip_invariance=True,
                infer_is_positive=True,
                fix_quantile_crossing=True,
            )
        )
        self._model = model
        return model

    def _forecast_batch(
        self, contexts: list[np.ndarray], steps: int
    ) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
        model = self._load()
        _, quantiles = model.forecast(
            horizon=steps,
            inputs=[np.asarray(c, dtype=np.float32) for c in contexts],
        )
        q = np.asarray(quantiles)  # (n, steps, 10): mean, then quantiles 0.1 .. 0.9
        return q[:, :, 1], q[:, :, 5], q[:, :, 9]


__all__ = ["ChronosForecaster", "RollingQuantileForecaster", "TimesFM25Forecaster"]
