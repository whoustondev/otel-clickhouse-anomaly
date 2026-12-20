CREATE DATABASE IF NOT EXISTS otel;

-- Forecast bands produced by the statistical baseline or optional foundation models (Chronos / TimesFM 2.5)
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
ORDER BY (metric_name, device_id, ts);

-- Point-in-time anomaly detections with scores and expected ranges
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
ORDER BY (metric_name, device_id, detected_at);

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
ORDER BY (device_id, window_start, incident_id);
