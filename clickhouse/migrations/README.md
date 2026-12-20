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
