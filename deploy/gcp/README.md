# Lightweight Google Cloud Deployment Path (Reference Config)

This folder provides a reference deployment layout for running the anomaly API and scheduled detector on **Google Cloud Run** backed by **ClickHouse Cloud** (or a self-hosted ClickHouse instance).

> **Note:** These files are provided as a starting point and have **not** been deployed to GCP. Review project IDs, Artifact Registry paths, Secret Manager entries, and IAM roles before applying.

## Architecture on GCP

1. **ClickHouse Cloud** (or GCE VM) stores OTel metrics, forecasts, anomalies, and correlated incidents.
2. **Cloud Run Service (`anomaly-api`)** serves `/health`, `/v1/anomalies`, `/v1/incidents`, and `/v1/forecasts`, scaling to zero when idle and reading `API_KEY` + `CLICKHOUSE_PASSWORD` from Secret Manager.
3. **Cloud Run Job + Cloud Scheduler (`anomaly-detector`)** runs `python -m detector.runner --once` every 5 minutes.
4. **Simulated Producer (optional Cloud Run Job or local container)** sends OTLP/HTTP metrics to an OTel Collector or ClickHouse Cloud OTLP endpoint.

## Quick Steps (when you are ready to deploy)

```bash
# 1. Build and push the container image to Artifact Registry
gcloud builds submit --tag us-central1-docker.pkg.dev/YOUR_PROJECT_ID/otel-anomaly/app:latest

# 2. Create secrets in Secret Manager
printf '%s' 'YOUR_CLICKHOUSE_PASSWORD' | gcloud secrets create clickhouse-password --data-file=-
printf '%s' 'YOUR_API_KEY'             | gcloud secrets create anomaly-api-key --data-file=-

# 3. Provision with Terraform (optional) or deploy via gcloud run services replace
cd deploy/gcp
terraform init
terraform plan -var="project_id=YOUR_PROJECT_ID" -var="clickhouse_host=YOUR_HOST.clickhouse.cloud"
```
