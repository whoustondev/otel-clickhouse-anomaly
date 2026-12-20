"""Simulated network-device telemetry producer emitting OTLP/HTTP metrics.

Generates realistic diurnal baselines plus injected single-metric and
multi-series correlated anomalies (latency, packet loss, interface errors)
for four simulated network devices.
"""

from __future__ import annotations

import argparse
import logging
import math
import os
import random
import time
from dataclasses import dataclass

from dotenv import load_dotenv

from producer.otlp_client import GaugePoint, send_otlp_metrics

load_dotenv()
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [network-producer] %(message)s",
)
logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class DeviceProfile:
    device_id: str
    role: str
    site: str
    base_latency_ms: float
    base_packet_loss_pct: float
    base_interface_errors: float


DEVICES: list[DeviceProfile] = [
    DeviceProfile("core-rtr-01", "core-router", "us-east", 12.0, 0.08, 0.4),
    DeviceProfile("edge-sw-02", "edge-switch", "us-east", 4.5, 0.04, 0.6),
    DeviceProfile("wan-gw-03", "wan-gateway", "us-west", 28.0, 0.15, 0.5),
    DeviceProfile("dc-fw-04", "firewall", "us-west", 6.5, 0.05, 0.3),
]

METRIC_META = {
    "network.device.latency_ms": ("ms", "Round-trip latency to device loopback"),
    "network.device.packet_loss_pct": ("%", "Percentage of dropped probe packets"),
    "network.device.interface_errors": ("1", "Interface CRC/input errors per interval"),
}

LABEL_METRIC = "labels.network.anomaly_injected"


def _mark(injected: set[str] | None, *metrics: str) -> None:
    if injected is not None:
        injected.update(metrics)


def label_point(
    device: DeviceProfile,
    metric_name: str,
    is_injected: bool,
    timestamp_ns: int,
) -> GaugePoint:
    """Ground-truth label: 1 if the producer injected an anomaly into this reading, else 0."""
    return GaugePoint(
        metric_name=LABEL_METRIC,
        value=1.0 if is_injected else 0.0,
        timestamp_ns=timestamp_ns,
        attributes={
            "device.id": device.device_id,
            "device.role": device.role,
            "site": device.site,
            "target.metric": metric_name,
        },
        unit="1",
        description="1 if an anomaly was injected into the target metric at this timestamp",
    )


def simulate_device_sample(
    device: DeviceProfile,
    ts_seconds: float,
    minutes_ago: float,
    rng: random.Random,
    inject_anomalies: bool = True,
    injected: set[str] | None = None,
) -> dict[str, float]:
    """Generate one timestamp's metrics for a device with optional injected anomalies.

    If ``injected`` is a set, the metric names that received an injected anomaly
    at this timestamp are added to it (ground-truth labels for evaluation).
    """
    # Smooth diurnal + short-period wave
    diurnal = math.sin(2.0 * math.pi * (ts_seconds / 86400.0))
    short_wave = math.sin(2.0 * math.pi * (ts_seconds / 3600.0))

    latency = (
        device.base_latency_ms * (1.0 + 0.12 * diurnal + 0.05 * short_wave)
        + rng.gauss(0.0, device.base_latency_ms * 0.04)
    )
    pkt_loss = (
        device.base_packet_loss_pct * (1.0 + 0.15 * diurnal)
        + rng.gauss(0.0, 0.015)
    )
    iface_err = (
        device.base_interface_errors * (1.0 + 0.10 * diurnal)
        + rng.gauss(0.0, 0.15)
    )

    if inject_anomalies:
        # 1. Correlated link congestion / flap on core-rtr-01 (~85-95 min ago)
        if device.device_id == "core-rtr-01" and 85.0 <= minutes_ago <= 94.0:
            latency += rng.uniform(75.0, 105.0)
            pkt_loss += rng.uniform(5.8, 9.2)
            iface_err += rng.uniform(32.0, 52.0)
            _mark(injected, "network.device.latency_ms", "network.device.packet_loss_pct", "network.device.interface_errors")

        # 2. Correlated WAN degradation on wan-gw-03 (~32-40 min ago)
        if device.device_id == "wan-gw-03" and 32.0 <= minutes_ago <= 39.0:
            latency += rng.uniform(105.0, 138.0)
            pkt_loss += rng.uniform(4.5, 7.0)
            _mark(injected, "network.device.latency_ms", "network.device.packet_loss_pct")

        # 3. Isolated SFP / CRC interface error burst on edge-sw-02 (~148-152 min ago)
        if device.device_id == "edge-sw-02" and 148.0 <= minutes_ago <= 152.0:
            iface_err += rng.uniform(35.0, 48.0)
            _mark(injected, "network.device.interface_errors")

        # 4. Isolated firewall latency spike on dc-fw-04 (~208-212 min ago)
        if device.device_id == "dc-fw-04" and 208.0 <= minutes_ago <= 212.0:
            latency += rng.uniform(34.0, 46.0)
            _mark(injected, "network.device.latency_ms")

        # 5. Recent live correlated blip on core-rtr-01 (~4-7 min ago)
        if device.device_id == "core-rtr-01" and 4.0 <= minutes_ago <= 7.0:
            latency += rng.uniform(58.0, 78.0)
            pkt_loss += rng.uniform(3.8, 5.5)
            _mark(injected, "network.device.latency_ms", "network.device.packet_loss_pct")

    return {
        "network.device.latency_ms": round(max(0.5, latency), 3),
        "network.device.packet_loss_pct": round(max(0.0, min(100.0, pkt_loss)), 4),
        "network.device.interface_errors": round(max(0.0, iface_err), 2),
    }


def generate_backfill_points(
    hours: float = 6.0,
    step_seconds: int = 60,
    seed: int = 42,
    inject_anomalies: bool = True,
    emit_labels: bool = True,
) -> list[GaugePoint]:
    rng = random.Random(seed)
    now = int(time.time())
    start = now - int(hours * 3600)
    points: list[GaugePoint] = []

    for ts in range(start, now + 1, step_seconds):
        minutes_ago = (now - ts) / 60.0
        ts_ns = ts * 1_000_000_000
        for device in DEVICES:
            injected: set[str] = set()
            sample = simulate_device_sample(
                device=device,
                ts_seconds=float(ts),
                minutes_ago=minutes_ago,
                rng=rng,
                inject_anomalies=inject_anomalies,
                injected=injected,
            )
            attrs = {
                "device.id": device.device_id,
                "device.role": device.role,
                "site": device.site,
            }
            for metric_name, val in sample.items():
                unit, desc = METRIC_META[metric_name]
                points.append(
                    GaugePoint(
                        metric_name=metric_name,
                        value=val,
                        timestamp_ns=ts_ns,
                        attributes=attrs,
                        unit=unit,
                        description=desc,
                    )
                )
                if emit_labels:
                    points.append(
                        label_point(device, metric_name, metric_name in injected, ts_ns)
                    )
    return points


def run_stream(
    endpoint: str,
    interval_seconds: int = 10,
    anomaly_probability: float = 0.04,
    seed: int | None = None,
    emit_labels: bool = True,
) -> None:
    rng = random.Random(seed)
    logger.info("Streaming live network telemetry to %s every %ds", endpoint, interval_seconds)
    while True:
        now = time.time()
        ts_ns = int(now * 1_000_000_000)
        points: list[GaugePoint] = []
        for device in DEVICES:
            injected: set[str] = set()
            sample = simulate_device_sample(
                device=device,
                ts_seconds=now,
                minutes_ago=0.0,
                rng=rng,
                inject_anomalies=False,
            )
            if rng.random() < anomaly_probability:
                sample["network.device.latency_ms"] = round(
                    sample["network.device.latency_ms"] + rng.uniform(55.0, 95.0), 3
                )
                sample["network.device.packet_loss_pct"] = round(
                    sample["network.device.packet_loss_pct"] + rng.uniform(3.5, 7.5), 4
                )
                injected.update(
                    {"network.device.latency_ms", "network.device.packet_loss_pct"}
                )
                logger.info("Injected live correlated spike on %s", device.device_id)

            attrs = {
                "device.id": device.device_id,
                "device.role": device.role,
                "site": device.site,
            }
            for metric_name, val in sample.items():
                unit, desc = METRIC_META[metric_name]
                points.append(
                    GaugePoint(
                        metric_name=metric_name,
                        value=val,
                        timestamp_ns=ts_ns,
                        attributes=attrs,
                        unit=unit,
                        description=desc,
                    )
                )
                if emit_labels:
                    points.append(
                        label_point(device, metric_name, metric_name in injected, ts_ns)
                    )

        sent = send_otlp_metrics(
            endpoint=endpoint,
            service_name="network-telemetry-producer",
            points=points,
            resource_attrs={"deployment.environment": "demo"},
        )
        logger.info("Emitted %d OTLP data points", sent)
        time.sleep(interval_seconds)


def main() -> None:
    parser = argparse.ArgumentParser(description="Simulated network telemetry OTLP producer")
    parser.add_argument("--mode", choices=["backfill", "stream", "both"], default="backfill")
    parser.add_argument("--hours", type=float, default=6.0, help="Backfill duration in hours")
    parser.add_argument("--step-seconds", type=int, default=60, help="Backfill resolution in seconds")
    parser.add_argument("--interval-seconds", type=int, default=15, help="Stream interval in seconds")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument(
        "--no-labels",
        action="store_true",
        help="Do not emit ground-truth labels.network.anomaly_injected points",
    )
    parser.add_argument(
        "--endpoint",
        default=os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://localhost:4318"),
    )
    args = parser.parse_args()

    if args.mode in ("backfill", "both"):
        points = generate_backfill_points(
            hours=args.hours,
            step_seconds=args.step_seconds,
            seed=args.seed,
            inject_anomalies=True,
            emit_labels=not args.no_labels,
        )
        sent = send_otlp_metrics(
            endpoint=args.endpoint,
            service_name="network-telemetry-producer",
            points=points,
            resource_attrs={"deployment.environment": "demo"},
        )
        logger.info(
            "Backfill complete: sent %d OTLP gauge data points (%.1fh @ %ds) to %s",
            sent,
            args.hours,
            args.step_seconds,
            args.endpoint,
        )

    if args.mode in ("stream", "both"):
        run_stream(
            endpoint=args.endpoint,
            interval_seconds=args.interval_seconds,
            emit_labels=not args.no_labels,
        )


if __name__ == "__main__":
    main()
