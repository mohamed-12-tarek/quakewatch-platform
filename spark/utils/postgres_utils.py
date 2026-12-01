
"""PostgreSQL upserts and Kafka alert/DLQ publishers used by foreachBatch."""

from __future__ import annotations

import logging
import os
from collections.abc import Iterable
from datetime import datetime, timezone
from typing import Any

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import DataFrame

logger = logging.getLogger(__name__)


def _as_utc(value: Any) -> Any:
    """Spark timestamps are timezone-naive; store them explicitly as UTC."""
    if isinstance(value, datetime) and value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value


def _connect():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "quakewatch_db"),
        user=os.getenv("POSTGRES_USER", "quakewatch"),
        password=os.getenv("POSTGRES_PASSWORD", ""),
        connect_timeout=10,
        application_name="quakewatch-spark",
    )


# NOTE: processed_at / updated_at / created_at / recorded_at are omitted from the INSERT
# column lists on purpose: they have DEFAULT NOW() and the tuples carry no value for them.


def _write_events_partition(rows: Iterable[Any]) -> None:
    data = []
    for row in rows:
        if row.event_id is None:
            continue
        data.append(
            (
                row.event_id,
                float(row.magnitude),
                row.place,
                float(row.longitude),
                float(row.latitude),
                None if row.depth_km is None else float(row.depth_km),
                _as_utc(row.event_ts),
                row.event_type,
                row.status,
                row.source,
                _as_utc(row.ingest_ts),
            )
        )
    if not data:
        return

    sql = """
        INSERT INTO earthquake_events (
            event_id, magnitude, place, longitude, latitude, depth_km,
            event_time, event_type, status, source, ingest_time
        ) VALUES %s
        ON CONFLICT (event_id) DO UPDATE SET
            magnitude = EXCLUDED.magnitude,
            place = EXCLUDED.place,
            longitude = EXCLUDED.longitude,
            latitude = EXCLUDED.latitude,
            depth_km = EXCLUDED.depth_km,
            event_time = EXCLUDED.event_time,
            event_type = EXCLUDED.event_type,
            status = EXCLUDED.status,
            source = EXCLUDED.source,
            ingest_time = EXCLUDED.ingest_time,
            processed_at = NOW()
        WHERE EXCLUDED.event_time >= earthquake_events.event_time
    """
    with _connect() as conn:
        with conn.cursor() as cur:
            execute_values(cur, sql, data, page_size=500)


def _write_aggregates_partition(rows: Iterable[Any]) -> None:
    data = []
    for row in rows:
        if row.window_start is None or row.window_end is None or row.grid_cell is None:
            continue
        data.append(
            (
                _as_utc(row.window_start),
                _as_utc(row.window_end),
                row.grid_cell,
                int(row.event_count),
                None if row.avg_magnitude is None else float(row.avg_magnitude),
                None if row.max_magnitude is None else float(row.max_magnitude),
                None if row.avg_depth is None else float(row.avg_depth),
            )
        )
    if not data:
        return

    sql = """
        INSERT INTO earthquake_aggregates (
            window_start, window_end, grid_cell, event_count,
            avg_magnitude, max_magnitude, avg_depth
        ) VALUES %s
        ON CONFLICT (window_start, window_end, grid_cell) DO UPDATE SET
            event_count = EXCLUDED.event_count,
            avg_magnitude = EXCLUDED.avg_magnitude,
            max_magnitude = EXCLUDED.max_magnitude,
            avg_depth = EXCLUDED.avg_depth,
            updated_at = NOW()
    """
    with _connect() as conn:
        with conn.cursor() as cur:
            execute_values(cur, sql, data, page_size=500)


def _write_alerts_partition(rows: Iterable[Any]) -> None:
    data = []
    for row in rows:
        if row.alert_id is None:
            continue
        data.append(
            (
                row.alert_id,
                row.event_id,
                row.grid_cell,
                row.alert_type,
                row.severity,
                row.description,
                None if row.magnitude is None else float(row.magnitude),
                None if row.anomaly_score is None else float(row.anomaly_score),
                _as_utc(row.detected_at),
            )
        )
    if not data:
        return

    sql = """
        INSERT INTO earthquake_alerts (
            alert_id, event_id, grid_cell, alert_type, severity,
            description, magnitude, anomaly_score, detected_at
        ) VALUES %s
        ON CONFLICT (alert_id) DO UPDATE SET
            event_id = EXCLUDED.event_id,
            grid_cell = EXCLUDED.grid_cell,
            alert_type = EXCLUDED.alert_type,
            severity = EXCLUDED.severity,
            description = EXCLUDED.description,
            magnitude = EXCLUDED.magnitude,
            anomaly_score = EXCLUDED.anomaly_score,
            detected_at = EXCLUDED.detected_at,
            created_at = earthquake_alerts.created_at
    """
    with _connect() as conn:
        with conn.cursor() as cur:
            execute_values(cur, sql, data, page_size=500)


def _write_dlq_partition(rows: Iterable[Any]) -> None:
    data = []
    for row in rows:
        if row.dlq_id is None:
            continue
        data.append(
            (
                row.dlq_id,
                row.event_id,
                row.error_reason,
                row.source,
                _as_utc(row.ingest_ts),
                row.payload,
            )
        )
    if not data:
        return

    sql = """
        INSERT INTO dlq_events (
            dlq_id, event_id, error_reason, source, ingest_time, payload
        ) VALUES %s
        ON CONFLICT (dlq_id) DO NOTHING
    """
    with _connect() as conn:
        with conn.cursor() as cur:
            execute_values(cur, sql, data, page_size=500)


def upsert_events(batch_df: DataFrame, _epoch_id: int) -> None:
    batch_df.foreachPartition(_write_events_partition)


def upsert_aggregates(batch_df: DataFrame, _epoch_id: int) -> None:
    batch_df.foreachPartition(_write_aggregates_partition)


def upsert_alerts(batch_df: DataFrame, _epoch_id: int) -> None:
    batch_df.foreachPartition(_write_alerts_partition)


def upsert_dlq(batch_df: DataFrame, _epoch_id: int) -> None:
    batch_df.foreachPartition(_write_dlq_partition)


def publish_alerts_to_kafka(batch_df: DataFrame, bootstrap_servers: str, topic: str) -> None:
    if batch_df.rdd.isEmpty():
        return
    (
        batch_df.selectExpr("alert_id AS key", "to_json(struct(*)) AS value")
        .write.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("topic", topic)
        .save()
    )


def write_alerts_and_publish(
    batch_df: DataFrame,
    _epoch_id: int,
    *,
    bootstrap_servers: str,
    topic: str,
) -> None:
    """Upsert alerts to PostgreSQL first, then publish to Kafka.

    A partial failure is possible across the two sinks; deterministic alert IDs
    make reprocessing idempotent.
    """
    upsert_alerts(batch_df, _epoch_id)
    publish_alerts_to_kafka(batch_df, bootstrap_servers, topic)


def publish_dlq_to_kafka(
    batch_df: DataFrame,
    _epoch_id: int,
    *,
    bootstrap_servers: str,
    topic: str,
) -> None:
    """foreachBatch handler: mirror DLQ rows to PostgreSQL, then publish to Kafka.

    ``foreachBatch`` always calls ``handler(batch_df, batch_id)``, so the batch id
    must be the second positional parameter and everything else keyword-only.
    """
    upsert_dlq(batch_df, _epoch_id)
    if batch_df.rdd.isEmpty():
        return
    (
        batch_df.selectExpr(
            "coalesce(event_id, 'unknown') AS key",
            "to_json(struct(dlq_id, event_id, payload, error_reason, source, ingest_time)) AS value",
        )
        .write.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("topic", topic)
        .save()
    )
