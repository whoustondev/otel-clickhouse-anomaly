# OpenTelemetry + ClickHouse Time-Series Anomaly Detection

An end-to-end observability and anomaly detection pipeline built around **OpenTelemetry (OTLP)**, **ClickHouse**, **Python forecasting & multi-series correlation**, an **API-key-protected FastAPI service**, and **Grafana** dashboards using the official ClickHouse plugin.

![Grafana Dashboard — core-rtr-01 correlated link-flap incident](docs/screenshots/grafana-overview-core-rtr-01.png)

## Architecture

```mermaid
flowchart LR
    P1[Network Telemetry Producer<br/>latency, packet loss, interface errors] -->|OTLP/HTTP protobuf| OTEL[OpenTelemetry Collector Contrib]
    P2[Optional Weather Producer<br/>Open-Meteo API] -->|OTLP/HTTP protobuf| OTEL
    OTEL -->|ClickHouse exporter| CH[(ClickHouse<br/>otel_metrics_gauge)]
    CH --> DET[Detector & Forecaster<br/>Statistical baseline / Chronos / TimesFM 2.5]
    DET -->|forecasts, anomalies,<br/>correlated_incidents| CH
    CH --> API[FastAPI Query Service<br/>X-API-Key protected]
    CH --> GRAF[Grafana OSS<br/>grafana-clickhouse-datasource]
```

```text
Simulated Producers (Network Devices + Optional Open-Meteo Weather)
        │  OTLP/HTTP (protobuf)
        ▼
OpenTelemetry Collector Contrib (otlp receiver -> batch -> clickhouse exporter)
        │
        ▼
ClickHouse (otel.otel_metrics_gauge, otel.forecasts, otel.anomalies, otel.correlated_incidents)
        ├──► Detector Worker (statistical robust Z-score default; optional Chronos / TimesFM 2.5)
        ├──► FastAPI Service (/health, /v1/anomalies, /v1/incidents, /v1/forecasts, /v1/detect)
        └──► Grafana Dashboards (raw series + forecast bands + anomaly markers + incident tables)
```

## Key Features

- **Real OTLP/HTTP Ingestion:** Simulated network-device telemetry (`network.device.latency_ms`, `network.device.packet_loss_pct`, `network.device.interface_errors`) with diurnal baselines and injected single-metric + multi-series correlated anomalies, plus an optional Open-Meteo weather producer (`weather.temperature_c`, `weather.humidity_pct`, `weather.wind_speed_kmh`).
- **ClickHouse Columnar Storage:** Uses the OpenTelemetry Collector Contrib ClickHouse exporter to populate `otel.otel_metrics_gauge`, paired with `ReplacingMergeTree` tables for `forecasts`, `anomalies`, and `correlated_incidents`.
- **Pluggable Forecasting & Anomaly Detection:**
  - **Default (`statistical`):** Lagged rolling median + MAD (robust Z-score) that runs instantly with zero model downloads and keeps sustained outages from contaminating their own baseline.
  - **Optional Foundation Models (Apache 2.0):** Drop-in adapter for **Amazon Chronos** (`FORECAST_MODEL=chronos`, Apache 2.0) and an interface for **TimesFM 2.5** (`FORECAST_MODEL=timesfm25`, Apache 2.0).
  - **License note on TimesFM 3.0:** TimesFM 3.0 weights carry a non-commercial / non-production license. This repository intentionally defaults to a pure statistical baseline and targets **Chronos (Apache 2.0)** or **TimesFM 2.5 (Apache 2.0)** for commercially usable foundation-model forecasting.
- **Multi-Series Correlated Incidents:** Groups anomalies firing across two or more metrics on the same device within a configurable time window (for example, a simultaneous latency spike + packet loss surge + interface error burst on `core-rtr-01`).
- **API-Key-Protected Query API:** FastAPI service requiring `X-API-Key` (constant-time check, fails closed if `API_KEY` is unset) to query recent anomalies, forecast bands, and correlated incidents or trigger an on-demand detection pass.
- **Provisioned Grafana Dashboards:** Auto-provisioned `grafana-clickhouse-datasource` and a multi-panel dashboard plotting raw series, expected forecast bands, red anomaly markers, KPI stats, and incident tables.

### Multi-Device View (`wan-gw-03`)

![Grafana Dashboard — wan-gw-03 WAN degradation incident](docs/screenshots/grafana-wan-gw-03.png)

## Quick Start (Docker Compose)

1. Copy the example environment file and set your own API key and passwords:

   ```bash
   cp .env.example .env
   ```

2. Start the stack:

   ```bash
   docker compose up -d --build
   ```

   To also enable the optional Open-Meteo weather producer:

   ```bash
   docker compose --profile weather up -d --build
   ```

3. Open Grafana at [http://localhost:3000](http://localhost:3000) (default user `admin`, password from `.env`) and open **Anomaly Detection → Network Telemetry — ClickHouse Anomaly Detection & Forecasts**.

4. Query the anomaly API:

   ```bash
   # Unauthenticated health check
   curl http://localhost:8080/health

   # Protected endpoints require X-API-Key
   curl -H "X-API-Key: $API_KEY" "http://localhost:8080/v1/anomalies?limit=10"
   curl -H "X-API-Key: $API_KEY" "http://localhost:8080/v1/incidents"
   curl -H "X-API-Key: $API_KEY" \
     "http://localhost:8080/v1/forecasts?device_id=core-rtr-01&metric_name=network.device.latency_ms&limit=20"
   ```

## Optional Foundation-Model Path (Chronos / TimesFM 2.5)

The default `FORECAST_MODEL=statistical` requires only `numpy` and `scipy`. To switch to **Amazon Chronos (Apache 2.0)** for zero-shot quantile forecasting:

```bash
pip install -r requirements-ml.txt
FORECAST_MODEL=chronos python -m detector.runner --once
```

## Running Tests

```bash
pip install -r requirements.txt
pytest -v
```

## What Is Implemented & Verified vs. Optional

| Component | Status | Notes |
| --- | --- | --- |
| Simulated network & weather OTLP producers | Implemented & verified | Sent 4,332 network points + 3 live Open-Meteo points through OTel Collector |
| OpenTelemetry Collector Contrib → ClickHouse | Implemented & verified | Verified natively with `otelcol-contrib 0.120.1` & ClickHouse `27.1.1` |
| Statistical baseline forecaster & correlator | Implemented & verified | Default backend; unit-tested & verified end-to-end on ClickHouse data |
| FastAPI service (`X-API-Key` auth) | Implemented & verified | Unit-tested & verified live (401 without/wrong key, 200 with valid key) |
| Grafana ClickHouse datasource & dashboard | Implemented & verified | Verified live in Grafana `11.5.2` + `grafana-clickhouse-datasource 4.26.0` (0 panel errors) |
| Chronos / TimesFM 2.5 foundation models | Optional adapter | Adapter code & `requirements-ml.txt` included; heavy model weights not downloaded by default |
| Docker Compose stack | Config provided | Standard Compose setup provided; verified natively on a host without Docker |
| Google Cloud Run / Terraform (`deploy/gcp/`) | Reference config only | Not deployed to GCP; see [deploy/gcp/README.md](deploy/gcp/README.md) |

## Project Layout

```text
.
├── api/                         # FastAPI service protected by X-API-Key
├── clickhouse/init/             # ClickHouse DDL (forecasts, anomalies, correlated_incidents)
├── deploy/gcp/                  # Reference Cloud Run YAML + Terraform config (not deployed)
├── detector/                    # Forecaster backends, multi-series correlator, ClickHouse IO
│   └── models/                  # statistical.py (default), foundation.py (Chronos / TimesFM 2.5)
├── docs/screenshots/            # Captured live Grafana dashboard screenshots
├── grafana/provisioning/        # ClickHouse datasource & dashboard provisioning JSON
├── otel/                        # OpenTelemetry Collector Contrib configuration
├── producer/                    # OTLP/HTTP network device & optional Open-Meteo weather producers
├── tests/                       # pytest unit tests for detector, correlator, and API auth
├── Dockerfile
├── docker-compose.yml
├── Makefile
├── requirements.txt
└── requirements-ml.txt
```
