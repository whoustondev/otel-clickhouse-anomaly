"""Multi-series correlated anomaly detection.

Groups anomalies occurring on the same device across two or more distinct
metrics within a configurable time window (e.g., latency spike + packet loss
surge + interface errors -> single correlated link-degradation incident).
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import datetime, timedelta

from detector.models.base import AnomalyRecord


@dataclass(frozen=True)
class CorrelatedIncident:
    incident_id: str
    window_start: datetime
    window_end: datetime
    device_id: str
    site: str
    metrics: list[str]
    anomaly_count: int
    max_score: float
    severity: str
    summary: str
    model_name: str


def detect_correlated_incidents(
    anomalies: list[AnomalyRecord],
    window_seconds: int = 300,
) -> list[CorrelatedIncident]:
    """Cluster per-device anomalies across multiple metrics within window_seconds."""
    by_device: dict[str, list[AnomalyRecord]] = {}
    for rec in anomalies:
        by_device.setdefault(rec.device_id, []).append(rec)

    incidents: list[CorrelatedIncident] = []
    gap = timedelta(seconds=window_seconds)

    for device_id, records in sorted(by_device.items()):
        ordered = sorted(records, key=lambda r: r.detected_at)
        clusters: list[list[AnomalyRecord]] = []
        current: list[AnomalyRecord] = []

        for rec in ordered:
            if not current:
                current = [rec]
                continue
            if rec.detected_at - current[-1].detected_at <= gap:
                current.append(rec)
            else:
                clusters.append(current)
                current = [rec]
        if current:
            clusters.append(current)

        for cluster in clusters:
            distinct_metrics = sorted({r.metric_name for r in cluster})
            if len(distinct_metrics) < 2:
                continue

            win_start = cluster[0].detected_at
            win_end = cluster[-1].detected_at
            max_score = max(r.score for r in cluster)
            severity = "critical" if max_score >= 8.0 or len(distinct_metrics) >= 3 else "high"
            site = cluster[0].site
            model_name = cluster[0].model_name

            raw_id = f"{device_id}|{win_start.isoformat()}|{','.join(distinct_metrics)}"
            incident_id = hashlib.sha256(raw_id.encode()).hexdigest()[:16]

            short_metrics = [m.split(".")[-1] for m in distinct_metrics]
            summary = (
                f"Correlated anomaly on {device_id} ({site}): "
                f"{', '.join(short_metrics)} spiked together "
                f"({len(cluster)} points, max score {max_score:.1f})"
            )

            incidents.append(
                CorrelatedIncident(
                    incident_id=incident_id,
                    window_start=win_start,
                    window_end=win_end,
                    device_id=device_id,
                    site=site,
                    metrics=distinct_metrics,
                    anomaly_count=len(cluster),
                    max_score=round(max_score, 3),
                    severity=severity,
                    summary=summary,
                    model_name=model_name,
                )
            )

    return incidents
