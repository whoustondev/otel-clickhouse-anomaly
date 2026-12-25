-- Retention for volumes created before the TTL settings were added.
-- Init scripts and the collector's table creation only apply to fresh tables, so run this
-- once against an existing volume. MODIFY TTL is a metadata change; expired rows are
-- removed later by background merges (or immediately with OPTIMIZE TABLE ... FINAL).
--
--   docker compose exec -T clickhouse clickhouse-client --user default --password "$CLICKHOUSE_PASSWORD" \
--     --multiquery < clickhouse/migrations/002_retention_ttl.sql
--
-- Check the result:
--   SELECT name, engine_full FROM system.tables WHERE database = 'otel' FORMAT Vertical

-- Derived results: 90 days
ALTER TABLE otel.forecasts MODIFY TTL toDateTime(ts) + INTERVAL 90 DAY;
ALTER TABLE otel.anomalies MODIFY TTL toDateTime(detected_at) + INTERVAL 90 DAY;
ALTER TABLE otel.correlated_incidents MODIFY TTL toDateTime(window_start) + INTERVAL 90 DAY;
ALTER TABLE otel.model_evaluation MODIFY TTL toDateTime(evaluated_at) + INTERVAL 90 DAY;

-- Raw OTLP metrics written by the collector: 30 days.
-- This pipeline only creates otel_metrics_gauge; the other metric tables are listed
-- commented out in case they exist. ClickHouse 25.3 has no ALTER TABLE IF EXISTS,
-- so uncomment one only if that table is present (check with SHOW TABLES FROM otel).
ALTER TABLE otel.otel_metrics_gauge MODIFY TTL toDateTime(TimeUnix) + INTERVAL 30 DAY;
-- ALTER TABLE otel.otel_metrics_sum MODIFY TTL toDateTime(TimeUnix) + INTERVAL 30 DAY;
-- ALTER TABLE otel.otel_metrics_histogram MODIFY TTL toDateTime(TimeUnix) + INTERVAL 30 DAY;
-- ALTER TABLE otel.otel_metrics_exponential_histogram MODIFY TTL toDateTime(TimeUnix) + INTERVAL 30 DAY;
-- ALTER TABLE otel.otel_metrics_summary MODIFY TTL toDateTime(TimeUnix) + INTERVAL 30 DAY;
