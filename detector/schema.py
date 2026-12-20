"""Schema checks for databases created by earlier versions of this project.

Older versions sorted ``forecasts`` by (metric_name, device_id, ts) and
``anomalies`` by (metric_name, device_id, detected_at). Because those tables use
ReplacingMergeTree, rows from a second model for the same device/metric/time
replaced the first model's rows, which makes a side-by-side model comparison
impossible. This module rebuilds those tables with ``model_name`` in the sorting
key, keeping the previous table as ``<table>__pre_model_key``.
"""

from __future__ import annotations

import logging

from clickhouse_connect.driver.client import Client

logger = logging.getLogger(__name__)

MODEL_KEY_TABLES = {
    "forecasts": ("(metric_name, device_id, ts, model_name)", "run_at", "toYYYYMM(ts)"),
    "anomalies": (
        "(metric_name, device_id, detected_at, model_name)",
        "created_at",
        "toYYYYMM(detected_at)",
    ),
}

EVALUATION_DDL = """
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
"""


def _sorting_key(client: Client, table: str) -> str | None:
    rows = client.query(
        "SELECT sorting_key FROM system.tables WHERE database = 'otel' AND name = %(t)s",
        parameters={"t": table},
    ).result_rows
    return str(rows[0][0]) if rows else None


def ensure_schema(client: Client) -> list[str]:
    """Create the evaluation table and rebuild result tables whose key lacks model_name."""
    changed: list[str] = []
    for table, (order_by, version_col, partition) in MODEL_KEY_TABLES.items():
        key = _sorting_key(client, table)
        if key is None or "model_name" in key:
            continue
        new = f"otel.{table}__model_key"
        backup = f"otel.{table}__pre_model_key"
        client.command(f"DROP TABLE IF EXISTS {new}")
        client.command(
            f"CREATE TABLE {new} AS otel.{table} "
            f"ENGINE = ReplacingMergeTree({version_col}) PARTITION BY {partition} "
            f"ORDER BY {order_by}"
        )
        client.command(f"INSERT INTO {new} SELECT * FROM otel.{table}")
        client.command(f"EXCHANGE TABLES otel.{table} AND {new}")
        client.command(f"DROP TABLE IF EXISTS {backup}")
        client.command(f"RENAME TABLE {new} TO {backup}")
        logger.info(
            "Rebuilt otel.%s with model_name in the sorting key (old copy: %s)", table, backup
        )
        changed.append(table)
    client.command(EVALUATION_DDL)
    return changed
