# Schema migrations

Databases created by the first version of this project sorted `forecasts` by
`(metric_name, device_id, ts)` and `anomalies` by `(metric_name, device_id, detected_at)`.
Those tables use `ReplacingMergeTree`, so a second model's rows for the same device,
metric, and timestamp replaced the first model's rows.

`detector.schema.ensure_schema()` fixes this automatically. It runs at the start of
`detector.runner`, `detector.compare`, and `detector.evaluate`. It rebuilds each table
with `model_name` added to the sorting key and keeps the old table as
`<table>__pre_model_key`. It also creates `otel.model_evaluation`.

`ALTER TABLE ... MODIFY ORDER BY` cannot be used here, because ClickHouse only allows
newly added columns in a modified sorting key (tested on ClickHouse 27.1.1).

Fresh installs get the new layout directly from `clickhouse/init/01_init.sql`.

## Retention TTL

Fresh installs keep raw OTLP metrics for 30 days (`ttl: 720h` in
`otel/otel-collector-config.yaml`) and `forecasts`, `anomalies`,
`correlated_incidents`, and `model_evaluation` for 90 days (TTL clauses in
`clickhouse/init/01_init.sql`).

Volumes created earlier keep their old settings (72 hours for raw metrics, no TTL on
the result tables), because init scripts only run on an empty data directory. Apply
`clickhouse/migrations/002_retention_ttl.sql` once to add the TTLs to an existing volume.

`detector.schema.ensure_schema()` rebuilds a result table with
`CREATE TABLE ... AS otel.<table>`, and on ClickHouse 25.3 that copy does not keep the
TTL (checked on 25.3.6). The rebuild only runs for tables whose sorting key lacks
`model_name`, which predates these TTLs, so afterwards re-run the matching
`ALTER TABLE ... MODIFY TTL` statement from `002_retention_ttl.sql`.
