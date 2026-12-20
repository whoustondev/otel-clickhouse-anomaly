"""Core data types and interface for forecasting/anomaly backends."""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import datetime


@dataclass(frozen=True)
class SeriesPoint:
    ts: datetime
    value: float


@dataclass(frozen=True)
class ForecastRecord:
    ts: datetime
    device_id: str
    site: str
    metric_name: str
    actual: float
    predicted: float
    lower_bound: float
    upper_bound: float
    model_name: str


@dataclass(frozen=True)
class AnomalyRecord:
    detected_at: datetime
    device_id: str
    site: str
    metric_name: str
    actual: float
    predicted: float
    lower_bound: float
    upper_bound: float
    score: float
    severity: str
    direction: str
    model_name: str
    details: str = ""


class BaseForecaster(ABC):
    name: str

    @abstractmethod
    def evaluate(
        self,
        device_id: str,
        site: str,
        metric_name: str,
        points: list[SeriesPoint],
    ) -> tuple[list[ForecastRecord], list[AnomalyRecord]]:
        """Return (forecasts, anomalies) for a chronologically ordered time series."""
