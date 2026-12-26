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


METRIC_LABELS = {
    "latency_ms": ("latency", "ms"),
    "packet_loss_pct": ("packet loss", "%"),
    "interface_errors": ("interface errors", "errors per interval"),
}


def _fmt(value: float) -> str:
    if abs(value) >= 100:
        return f"{value:.0f}"
    if abs(value) >= 10:
        return f"{value:.1f}"
    return f"{value:.2f}"


def _likely_cause(rising: set[str], falling: set[str]) -> str:
    """Plain-language hypothesis based on which metrics rose and which fell."""
    if not rising:
        return (
            "Readings dropped below the expected range, which can happen after a "
            "traffic shift or a monitoring gap; check whether the device is still reporting."
        )
    if rising == {"latency_ms", "packet_loss_pct", "interface_errors"}:
        cause = (
            "Latency, packet loss, and interface errors rose together, which is "
            "consistent with a failing link, a bad cable or optic, or an unstable interface."
        )
    elif rising == {"latency_ms", "packet_loss_pct"}:
        cause = (
            "Latency and packet loss rose together without a matching rise in interface "
            "errors, which is consistent with congestion or degradation on the path beyond this device."
        )
    elif rising == {"interface_errors", "packet_loss_pct"}:
        cause = (
            "Interface errors and packet loss rose together, which is consistent with a "
            "physical-layer problem such as a failing cable, optic, or port."
        )
    elif rising == {"interface_errors", "latency_ms"}:
        cause = (
            "Interface errors rose along with latency, which can indicate errors or "
            "retransmissions on a local interface affecting response times."
        )
    elif len(rising) == 1:
        only = next(iter(rising))
        label = METRIC_LABELS.get(only, (only, ""))[0]
        cause = f"The only metric that rose above its expected range during this window was {label}."
    else:
        cause = "Several metrics rose above their expected ranges at about the same time."
    if falling:
        names = sorted(METRIC_LABELS.get(m, (m.replace("_", " "), ""))[0] for m in falling)
        cause += (
            f" Meanwhile {' and '.join(names)} dipped below the expected range, "
            "which is a smaller change in the other direction."
        )
    return cause


def describe_incident(
    device_id: str,
    site: str,
    cluster: list[AnomalyRecord],
    distinct_metrics: list[str],
) -> str:
    """Build a plain-language incident summary from the clustered anomalies."""
    start = cluster[0].detected_at
    end = cluster[-1].detected_at
    duration_min = int(round((end - start).total_seconds() / 60.0)) + 1
    parts: list[str] = []
    rising: set[str] = set()
    falling: set[str] = set()
    for metric in distinct_metrics:
        recs = [r for r in cluster if r.metric_name == metric]
        short = metric.split(".")[-1]
        label, unit = METRIC_LABELS.get(short, (short.replace("_", " "), ""))
        # Use the most extreme reading in the dominant direction.
        above = [r for r in recs if r.direction == "above"]
        below = [r for r in recs if r.direction == "below"]
        if len(above) >= len(below):
            worst = max(above, key=lambda r: r.actual)
            verb = "rose to"
            rising.add(short)
        else:
            worst = min(below, key=lambda r: r.actual)
            verb = "fell to"
            falling.add(short)
        unit_txt = f" {unit}" if unit and unit != "%" else unit
        parts.append(
            f"{label} {verb} {_fmt(worst.actual)}{unit_txt} "
            f"(expected about {_fmt(worst.predicted)}{unit_txt})"
        )
    if len(parts) > 1:
        metrics_txt = ", ".join(parts[:-1]) + ", and " + parts[-1]
    else:
        metrics_txt = parts[0]
    when = f"{start:%b %d %H:%M}"
    span = (
        f"at {when} UTC"
        if duration_min <= 1
        else f"from {when} to {end:%H:%M} UTC (about {duration_min} minutes)"
    )
    cause = _likely_cause(rising, falling)
    return (
        f"On {device_id} ({site}), {metrics_txt} {span}. {cause} "
        f"{len(cluster)} anomalous readings across {len(distinct_metrics)} metrics; "
        f"highest anomaly score {max(r.score for r in cluster):.1f}."
    )


WEATHER_METRIC_LABELS = {
    "temperature_c": ("temperature", "°C"),
    "humidity_pct": ("humidity", "%"),
    "wind_speed_kmh": ("wind speed", "km/h"),
    "wind_gusts_kmh": ("wind gusts", "km/h"),
    "precipitation_mm": ("precipitation", "mm"),
    "pressure_hpa": ("barometric pressure", "hPa"),
    "feels_like_c": ("feels-like temperature", "°C"),
    "uv_index": ("UV index", ""),
}


def describe_weather_incident(
    device_id: str,
    site: str,
    cluster: list[AnomalyRecord],
    distinct_metrics: list[str],
) -> str:
    """Plain-language summary for weather anomalies, without network cause guesses."""
    start = cluster[0].detected_at
    end = cluster[-1].detected_at
    duration_min = int(round((end - start).total_seconds() / 60.0)) + 1
    parts: list[str] = []
    for metric in distinct_metrics:
        recs = [r for r in cluster if r.metric_name == metric]
        short = metric.split(".")[-1]
        label, unit = WEATHER_METRIC_LABELS.get(short, (short.replace("_", " "), ""))
        above = [r for r in recs if r.direction == "above"]
        below = [r for r in recs if r.direction == "below"]
        if len(above) >= len(below):
            worst = max(above, key=lambda r: r.actual)
            verb = "rose to"
        else:
            worst = min(below, key=lambda r: r.actual)
            verb = "fell to"
        unit_txt = unit if unit == "%" else f" {unit}"
        parts.append(
            f"{label} {verb} {_fmt(worst.actual)}{unit_txt} "
            f"(expected about {_fmt(worst.predicted)}{unit_txt})"
        )
    metrics_txt = parts[0] if len(parts) == 1 else ", ".join(parts[:-1]) + ", and " + parts[-1]
    when = f"{start:%b %d %H:%M}"
    span = (
        f"at {when} UTC"
        if duration_min <= 1
        else f"from {when} to {end:%H:%M} UTC (about {duration_min} minutes)"
    )
    return (
        f"Weather at {site} ({device_id}): {metrics_txt} {span}. "
        f"{len(cluster)} anomalous weather readings across {len(distinct_metrics)} weather metrics; "
        f"highest anomaly score {max(r.score for r in cluster):.1f}. "
        "Weather is scored separately from the simulated network devices."
    )


def _correlate_group(
    anomalies: list[AnomalyRecord],
    window_seconds: int,
    weather: bool,
) -> list[CorrelatedIncident]:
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

            raw_id = (
                f"{device_id}|{win_start.isoformat()}|{','.join(distinct_metrics)}"
                f"|{cluster[0].model_name}"
            )
            incident_id = hashlib.sha256(raw_id.encode()).hexdigest()[:16]

            summary = (
                describe_weather_incident(device_id, site, cluster, distinct_metrics)
                if weather
                else describe_incident(device_id, site, cluster, distinct_metrics)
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


def detect_correlated_incidents(
    anomalies: list[AnomalyRecord],
    window_seconds: int = 300,
) -> list[CorrelatedIncident]:
    """Cluster per-device anomalies across multiple metrics within window_seconds.

    Weather anomalies (metric names starting with `weather.`) are clustered only
    with other weather anomalies, and network anomalies only with network ones, so
    a weather change is never reported as part of a network incident.
    """
    network = [r for r in anomalies if not r.metric_name.startswith("weather.")]
    weather = [r for r in anomalies if r.metric_name.startswith("weather.")]
    incidents = _correlate_group(network, window_seconds, weather=False)
    incidents.extend(_correlate_group(weather, window_seconds, weather=True))
    return incidents
