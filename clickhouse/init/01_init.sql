CREATE DATABASE IF NOT EXISTS otel;

-- Retention: forecasts, anomalies, correlated_incidents, and model_evaluation keep 90 days.
-- Raw OTLP metrics land in tables the OpenTelemetry Collector creates (otel_metrics_gauge, ...);
-- their retention is set by "ttl:" in otel/otel-collector-config.yaml (30 days).
-- These statements only run on a fresh volume. For an existing volume, apply
-- clickhouse/migrations/002_retention_ttl.sql (see clickhouse/migrations/README.md).

-- Forecast bands produced by the statistical baseline or optional foundation models (Chronos / TimesFM 2.5).
-- model_name is part of the sorting key so results from different models for the same
-- device/metric/timestamp are kept side by side instead of replacing each other.
CREATE TABLE IF NOT EXISTS otel.forecasts
(
    ts           DateTime64(3, 'UTC'),
    device_id    LowCardinality(String),
    site         LowCardinality(String),
    metric_name  LowCardinality(String),
    actual       Float64,
    predicted    Float64,
    lower_bound  Float64,
    upper_bound  Float64,
    model_name   LowCardinality(String),
    run_at       DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(run_at)
PARTITION BY toYYYYMM(ts)
ORDER BY (metric_name, device_id, ts, model_name)
TTL toDateTime(ts) + INTERVAL 90 DAY;

-- Point-in-time anomaly detections with scores and expected ranges (one row per model)
CREATE TABLE IF NOT EXISTS otel.anomalies
(
    anomaly_id   UUID DEFAULT generateUUIDv4(),
    detected_at  DateTime64(3, 'UTC'),
    device_id    LowCardinality(String),
    site         LowCardinality(String),
    metric_name  LowCardinality(String),
    actual       Float64,
    predicted    Float64,
    lower_bound  Float64,
    upper_bound  Float64,
    score        Float64,
    severity     LowCardinality(String),
    direction    LowCardinality(String),
    model_name   LowCardinality(String),
    details      String DEFAULT '',
    created_at   DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(created_at)
PARTITION BY toYYYYMM(detected_at)
ORDER BY (metric_name, device_id, detected_at, model_name)
TTL toDateTime(detected_at) + INTERVAL 90 DAY;

-- Multi-series correlated incidents (e.g., latency spike + packet loss surge on the same device)
CREATE TABLE IF NOT EXISTS otel.correlated_incidents
(
    incident_id     String,
    window_start    DateTime64(3, 'UTC'),
    window_end      DateTime64(3, 'UTC'),
    device_id       LowCardinality(String),
    site            LowCardinality(String),
    metrics         Array(String),
    anomaly_count   UInt32,
    max_score       Float64,
    severity        LowCardinality(String),
    summary         String,
    model_name      LowCardinality(String),
    created_at      DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(created_at)
PARTITION BY toYYYYMM(window_start)
ORDER BY (device_id, window_start, incident_id)
TTL toDateTime(window_start) + INTERVAL 90 DAY;

-- Detection quality per model, measured against the anomalies the producer injected
-- (ground-truth labels emitted as labels.network.anomaly_injected).
CREATE TABLE IF NOT EXISTS otel.model_evaluation
(
    evaluated_at        DateTime64(3, 'UTC') DEFAULT now64(3),
    model_name          LowCardinality(String),
    device_id           LowCardinality(String),
    metric_name         LowCardinality(String),
    points_evaluated    UInt32,
    injected_points     UInt32,
    detected_points     UInt32,
    true_positives      UInt32,
    false_positives     UInt32,
    false_negatives     UInt32,
    true_negatives      UInt32,
    precision           Float64,
    recall              Float64,
    f1                  Float64,
    false_positive_rate Float64,
    label_source        LowCardinality(String),
    scope               LowCardinality(String) DEFAULT 'model'
)
ENGINE = ReplacingMergeTree(evaluated_at)
ORDER BY (model_name, device_id, metric_name)
TTL toDateTime(evaluated_at) + INTERVAL 90 DAY;
