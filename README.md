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

- **Real OTLP/HTTP Ingestion:** Simulated network-device telemetry (`network.device.latency_ms`, `network.device.packet_loss_pct`, `network.device.interface_errors`) with diurnal baselines and injected single-metric + multi-series correlated anomalies, plus an optional Open-Meteo weather producer (`weather.temperature_c`, `weather.humidity_pct`, `weather.wind_speed_kmh`, `weather.pressure_hpa`, `weather.precipitation_mm`, `weather.feels_like_c`, `weather.uv_index`).
- **ClickHouse Columnar Storage:** Uses the OpenTelemetry Collector Contrib ClickHouse exporter to populate `otel.otel_metrics_gauge`, paired with `ReplacingMergeTree` tables for `forecasts`, `anomalies`, and `correlated_incidents`.
- **Pluggable Forecasting & Anomaly Detection:**
  - **Default (`statistical`):** Lagged rolling median + MAD (robust Z-score) that runs instantly with zero model downloads and keeps sustained outages from contaminating their own baseline.
  - **Optional Foundation Models (Apache 2.0):** **Amazon Chronos-Bolt** (`FORECAST_MODEL=chronos`, checkpoint `amazon/chronos-bolt-tiny`) and **Google TimesFM 2.5** (`FORECAST_MODEL=timesfm25`, checkpoint `google/timesfm-2.5-200m-pytorch`). Both have been run on CPU (see [Model Comparison & Evaluation](#model-comparison--evaluation)).
  - **Model Comparison:** Each model's forecasts, anomalies, and incidents are stored with its `model_name`, and Grafana shows the three models' forecast bands and anomaly markers on the same charts.
  - **Ground-Truth Labels & Evaluation:** The network producer also emits `labels.network.anomaly_injected` (1 when it injected an anomaly into a reading, 0 otherwise). `python -m detector.evaluate` scores each model against those labels: precision, recall, F1, and false-positive rate.
  - **Weather Context:** Hourly Open-Meteo history for Lakeland, FL can be backfilled and shown next to network latency on the dashboard. It is context only (see limitations below).
  - **License note on TimesFM 3.0:** TimesFM 3.0 weights carry a non-commercial / non-production license. This repository intentionally defaults to a pure statistical baseline and targets **Chronos (Apache 2.0)** or **TimesFM 2.5 (Apache 2.0)** for commercially usable foundation-model forecasting.
- **Multi-Series Correlated Incidents:** Groups anomalies firing across two or more metrics on the same device within a configurable time window (for example, a simultaneous latency spike + packet loss surge + interface error burst on `core-rtr-01`). Each incident gets a plain-language summary that says which metrics rose or fell, by how much compared with the expected value, when, and what the pattern is consistent with.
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

## Model Comparison & Evaluation

![Grafana model comparison for core-rtr-01](docs/screenshots/grafana-model-comparison-core-rtr-01.png)

Run all three models on the same data and score them:

```bash
pip install -r requirements-ml.txt   # torch (CPU), chronos-forecasting, timesfm[torch]==2.0.2
python -m detector.compare --models statistical,chronos,timesfm25 --lookback-minutes 1440
```

Or run one model at a time with `python -m detector.runner --once --model chronos` (or `timesfm25`).

### How the foundation models detect anomalies

Chronos-Bolt and TimesFM 2.5 use the same rolling-origin procedure. After 64 points of context, each model forecasts the next 16 points from the history before them, so a point is never part of the context used to predict it. A point is flagged when it falls outside the model's p10-p90 forecast band and its deviation score is at least 3.5. Points a model already flagged are left out of later contexts, so a sustained incident does not widen its own band. The earlier Chronos adapter asked for the 0.05 and 0.95 quantiles, but Chronos-Bolt only provides 0.1 to 0.9, so it silently used 0.1 and 0.9. The band is now requested as p10-p90 explicitly.

### Results on the stored 6-hour backfill (Dec 19, 2026, 18:04-00:04 UTC)

The stored backfill was generated before the producer recorded labels, so its labels were reconstructed from the producer's fixed backfill schedule and stored as `labels.network.anomaly_injected.reconstructed` (`python -m producer.label_backfill`). There are 64 injected readings out of 4,332.

Each model on the readings it scored:

| Model | Readings scored | Injected | Caught | Missed | False alarms | Precision | Recall | F1 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Chronos-Bolt tiny | 3,564 | 64 | 64 | 0 | 1 | 0.985 | 1.000 | 0.992 |
| TimesFM 2.5 | 3,564 | 64 | 64 | 0 | 2 | 0.970 | 1.000 | 0.985 |
| Statistical robust Z-score | 4,332 | 64 | 64 | 0 | 38 | 0.627 | 1.000 | 0.771 |

Like-for-like, on the 3,564 readings that all three models scored (the foundation models skip the first 64 points of each series as context):

| Model | Readings scored | Injected | Caught | Missed | False alarms | Precision | Recall | F1 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Chronos-Bolt tiny | 3,564 | 64 | 64 | 0 | 1 | 0.985 | 1.000 | 0.992 |
| TimesFM 2.5 | 3,564 | 64 | 64 | 0 | 2 | 0.970 | 1.000 | 0.985 |
| Statistical robust Z-score | 3,564 | 64 | 64 | 0 | 31 | 0.674 | 1.000 | 0.805 |

All three models caught every injected reading. Most of the statistical model's false alarms are small deviations on low-noise series, such as latency moving by about 1 ms or packet loss dropping to 0. On a CPU, the Chronos pass over the 12 series took about 4 seconds and the TimesFM 2.5 pass about 16 seconds, including model loading.

Limits of these numbers: they come from one simulated 6-hour backfill with large injected spikes, one random seed, and default thresholds. They do not show how the models perform on real network telemetry or on smaller anomalies.

The full report is in [docs/results/evaluation.json](docs/results/evaluation.json).

### Weather context

`python -m producer.weather_producer --align-to-network` downloads hourly Open-Meteo history (historical forecast API) for the time range of the stored network readings and sends it through the collector. It stores hourly values (`source=open-meteo-hourly`) and values linearly interpolated to each network timestamp (`source=open-meteo-hourly-interpolated`). `python -m detector.weather_context` reports the weather during each correlated incident and in the hour before it ([docs/results/weather-context.json](docs/results/weather-context.json)).

For this backfill, Lakeland weather changed gradually: temperature fell from about 17 °C to about 11 °C, humidity ranged from 43% to 69%, and there was no precipitation. Nothing in the weather stands out at the incident times. The network telemetry is simulated and is not tied to Lakeland, so the dashboard shows weather as context only, and no weather/network correlation is claimed.

### Schema change for existing databases

Older databases sorted `forecasts` and `anomalies` without `model_name`, so a second model's rows replaced the first model's. The detector now rebuilds those tables with `model_name` in the sorting key and keeps the old tables as `*__pre_model_key`. See [clickhouse/migrations/README.md](clickhouse/migrations/README.md).

## Optional Foundation-Model Path (Chronos / TimesFM 2.5)

The default `FORECAST_MODEL=statistical` requires only `numpy` and `scipy`. To switch to **Amazon Chronos (Apache 2.0)** for zero-shot quantile forecasting:

```bash
pip install -r requirements-ml.txt
FORECAST_MODEL=chronos python -m detector.runner --once

# TimesFM 2.5 (included in requirements-ml.txt as timesfm[torch]==2.0.2)
FORECAST_MODEL=timesfm25 python -m detector.runner --once
```

## Running Tests

```bash
pip install -r requirements.txt
python -m pytest -v
```

## What Is Implemented & Verified vs. Optional

| Component | Status | Notes |
| --- | --- | --- |
| Simulated network & weather OTLP producers | Implemented & verified | Sent 4,332 network points + 3 live Open-Meteo points through OTel Collector |
| OpenTelemetry Collector Contrib → ClickHouse | Implemented & verified | Verified natively with `otelcol-contrib 0.120.1` & ClickHouse `27.1.1` |
| Statistical baseline forecaster & correlator | Implemented & verified | Default backend; unit-tested & verified end-to-end on ClickHouse data |
| FastAPI service (`X-API-Key` auth) | Implemented & verified | Unit-tested & verified live (401 without/wrong key, 200 with valid key) |
| Grafana ClickHouse datasource & dashboard | Implemented & verified | Verified live in Grafana `11.5.2` + `grafana-clickhouse-datasource 4.26.0` (0 panel errors) |
| Chronos-Bolt tiny | Implemented & verified | Run on CPU on the stored backfill; results above |
| TimesFM 2.5 (`google/timesfm-2.5-200m-pytorch`, Apache 2.0) | Implemented & verified | Run on CPU with `timesfm` 2.0.2 on the stored backfill; results above |
| Ground-truth labels & evaluation | Implemented & verified | Evaluation verified with labels reconstructed for the stored backfill. The producer's new label emission is unit-tested. Labels generated by the updated producer were sent through the collector successfully, but they carried current timestamps, so they did not line up with the stored backfill and were removed again. A fresh backfill with producer-emitted labels has not been evaluated end to end |
| Weather history & context | Implemented & verified | Hourly Open-Meteo history stored and shown on the dashboard; context only, no correlation claimed |
| Plain-language incident summaries | Implemented & verified | Unit-tested and checked on stored incidents |
| Docker Compose stack | Config provided | Still not run locally (Docker is not installed on the development host). A GitHub Actions workflow (`.github/workflows/ci.yml`) is set up to start it, but the workflow has not run because this branch has not been pushed |
| GitHub Actions CI | Added, not run | Runs unit tests and a Compose smoke test on GitHub-hosted runners once pushed |
| Google Cloud Run / Terraform (`deploy/gcp/`) | Reference config only | Not deployed to GCP; see [deploy/gcp/README.md](deploy/gcp/README.md) |

## Project Layout

```text
.
├── api/                         # FastAPI service protected by X-API-Key
├── .github/workflows/           # CI: unit tests + Docker Compose smoke test
├── clickhouse/init/             # ClickHouse DDL (forecasts, anomalies, correlated_incidents, model_evaluation)
├── clickhouse/migrations/       # Notes on upgrading older databases to per-model sorting keys
├── deploy/gcp/                  # Reference Cloud Run YAML + Terraform config (not deployed)
├── detector/                    # Forecaster backends, multi-series correlator, ClickHouse IO
│   └── models/                  # statistical.py (default), foundation.py (Chronos / TimesFM 2.5)
├── docs/results/                # Evaluation and weather-context reports (JSON)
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

## License

MIT License. Copyright (c) 2026 William Houston. See [LICENSE](LICENSE).

The optional models keep their own licenses: Chronos-Bolt and TimesFM 2.5 are Apache 2.0. TimesFM 3.0 weights are not used because they are licensed for non-commercial, non-production use.
