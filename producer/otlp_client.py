"""OTLP/HTTP protobuf client for emitting gauge metrics with explicit timestamps.

Using the official OpenTelemetry protobuf schema lets both historical backfill
and live streaming flow through the exact same OpenTelemetry Collector OTLP/HTTP
pipeline into ClickHouse.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Iterable

import requests
from opentelemetry.proto.collector.metrics.v1.metrics_service_pb2 import (
    ExportMetricsServiceRequest,
)
from opentelemetry.proto.common.v1.common_pb2 import AnyValue, KeyValue
from opentelemetry.proto.metrics.v1.metrics_pb2 import (
    Gauge,
    Metric,
    NumberDataPoint,
    ResourceMetrics,
    ScopeMetrics,
)
from opentelemetry.proto.resource.v1.resource_pb2 import Resource

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class GaugePoint:
    metric_name: str
    value: float
    timestamp_ns: int
    attributes: dict[str, str]
    unit: str = ""
    description: str = ""


def _kv(key: str, value: str) -> KeyValue:
    return KeyValue(key=key, value=AnyValue(string_value=str(value)))


def build_otlp_request(
    service_name: str,
    points: Iterable[GaugePoint],
    resource_attrs: dict[str, str] | None = None,
) -> ExportMetricsServiceRequest:
    grouped: dict[str, list[GaugePoint]] = {}
    for pt in points:
        grouped.setdefault(pt.metric_name, []).append(pt)

    metrics: list[Metric] = []
    for metric_name, metric_points in grouped.items():
        first = metric_points[0]
        dps = [
            NumberDataPoint(
                time_unix_nano=pt.timestamp_ns,
                start_time_unix_nano=pt.timestamp_ns,
                as_double=float(pt.value),
                attributes=[_kv(k, v) for k, v in sorted(pt.attributes.items())],
            )
            for pt in metric_points
        ]
        metrics.append(
            Metric(
                name=metric_name,
                description=first.description,
                unit=first.unit,
                gauge=Gauge(data_points=dps),
            )
        )

    res_attributes = [_kv("service.name", service_name)]
    if resource_attrs:
        for k, v in sorted(resource_attrs.items()):
            res_attributes.append(_kv(k, v))

    return ExportMetricsServiceRequest(
        resource_metrics=[
            ResourceMetrics(
                resource=Resource(attributes=res_attributes),
                scope_metrics=[
                    ScopeMetrics(
                        metrics=metrics,
                    )
                ],
            )
        ]
    )


def send_otlp_metrics(
    endpoint: str,
    service_name: str,
    points: list[GaugePoint],
    resource_attrs: dict[str, str] | None = None,
    batch_size: int = 500,
    timeout_seconds: float = 10.0,
) -> int:
    """Send GaugePoints to an OTLP/HTTP collector endpoint in batches."""
    url = endpoint.rstrip("/")
    if not url.endswith("/v1/metrics"):
        url = f"{url}/v1/metrics"

    sent = 0
    for i in range(0, len(points), batch_size):
        chunk = points[i : i + batch_size]
        req = build_otlp_request(service_name, chunk, resource_attrs=resource_attrs)
        resp = requests.post(
            url,
            data=req.SerializeToString(),
            headers={"Content-Type": "application/x-protobuf"},
            timeout=timeout_seconds,
        )
        resp.raise_for_status()
        sent += len(chunk)
    return sent
