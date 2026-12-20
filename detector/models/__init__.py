"""Forecasting and anomaly scoring backends."""

from detector.models.base import AnomalyRecord, BaseForecaster, ForecastRecord, SeriesPoint
from detector.models.foundation import ChronosForecaster, TimesFM25Forecaster
from detector.models.statistical import StatisticalForecaster


def build_forecaster(model_name: str, z_threshold: float = 3.5) -> BaseForecaster:
    normalized = (model_name or "statistical").strip().lower()
    if normalized in ("statistical", "zscore", "baseline"):
        return StatisticalForecaster(z_threshold=z_threshold)
    if normalized in ("chronos", "chronos-bolt"):
        return ChronosForecaster(z_threshold=z_threshold)
    if normalized in ("timesfm", "timesfm25", "timesfm-2.5"):
        return TimesFM25Forecaster(z_threshold=z_threshold)
    raise ValueError(
        f"Unsupported FORECAST_MODEL={model_name!r}. "
        "Choose 'statistical' (default), 'chronos' (Apache 2.0), or 'timesfm25' (Apache 2.0)."
    )


__all__ = [
    "AnomalyRecord",
    "BaseForecaster",
    "ChronosForecaster",
    "ForecastRecord",
    "SeriesPoint",
    "StatisticalForecaster",
    "TimesFM25Forecaster",
    "build_forecaster",
]
