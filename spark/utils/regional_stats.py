"""Regional window statistics, hotspot flags, and anomaly alerts.

Runs inside a ``foreachBatch`` sink. Each closed tumbling window is compared with
the cell's previously stored windows in ``regional_statistics`` (the blueprint
explicitly allows a rolling baseline from stored aggregates). The pure rules live
in ``spark.transformations.anomaly`` so warm-up and zero-variance behaviour are
unit-tested without Spark.

The handler is deliberately driver-side and sequential: window volume is small,
and processing windows in (cell, time) order lets a backlog build its baseline
in the same batch. Writes are idempotent upserts keyed by
(window_start, grid_cell) and by deterministic alert ID.
"""

from __future__ import annotations

import logging
from datetime import datetime
from typing import Any

from pyspark.sql import DataFrame

from spark.schemas.alert_schema import ALERT_SCHEMA
from spark.transformations.anomaly import (
    Baseline,
    compute_baseline,
    describe_anomaly,
    describe_hotspot,
    is_hotspot,
    regional_alert_id,
)
from spark.utils.postgres_utils import (
    _as_utc,
    _connect,
    publish_alerts_to_kafka,
    upsert_alerts,
)

logger = logging.getLogger(__name__)

REGIONAL_UPSERT = """
    INSERT INTO regional_statistics (
        window_start, grid_cell, event_count, avg_magnitude, max_magnitude,
        anomaly_score, baseline_samples, is_hotspot
    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
    ON CONFLICT (window_start, grid_cell) DO UPDATE SET
        event_count = EXCLUDED.event_count,
        avg_magnitude = EXCLUDED.avg_magnitude,
        max_magnitude = EXCLUDED.max_magnitude,
        anomaly_score = EXCLUDED.anomaly_score,
        baseline_samples = EXCLUDED.baseline_samples,
        is_hotspot = EXCLUDED.is_hotspot,
        updated_at = NOW()
"""


def _baseline_history(
    cur: Any, grid_cell: str, window_start: datetime, limit: int
) -> list[int]:
    cur.execute(
        """
        SELECT event_count
        FROM regional_statistics
        WHERE grid_cell = %s AND window_start < %s
        ORDER BY window_start DESC
        LIMIT %s
        """,
        (grid_cell, window_start, limit),
    )
    # Oldest -> newest so max_samples keeps the most recent observations.
    return [row[0] for row in cur.fetchall()][::-1]


def _alert_row(
    *,
    alert_type: str,
    grid_cell: str,
    window_start: datetime,
    window_end: datetime,
    severity: str,
    description: str,
    magnitude: float | None,
    anomaly_score: float | None,
) -> dict[str, Any]:
    return {
        "alert_id": regional_alert_id(alert_type, grid_cell, window_start),
        "event_id": None,
        "grid_cell": grid_cell,
        "alert_type": alert_type,
        "severity": severity,
        "description": description,
        "magnitude": magnitude,
        "anomaly_score": anomaly_score,
        "detected_at": window_end,
    }


def write_regional_statistics(
    batch_df: DataFrame,
    _epoch_id: int,
    *,
    min_baseline_samples: int,
    baseline_windows: int,
    z_threshold: float,
    hotspot_min_events: int,
    hotspot_min_magnitude: float,
    bootstrap_servers: str,
    alerts_topic: str,
) -> None:
    rows = batch_df.collect()
    if not rows:
        return

    # Deterministic order: per cell, oldest window first.
    rows.sort(key=lambda row: (row.grid_cell or "", row.window_start))
    alerts: list[dict[str, Any]] = []
    written = 0

    with _connect() as conn:
        with conn.cursor() as cur:
            for row in rows:
                if (
                    row.window_start is None
                    or row.window_end is None
                    or row.grid_cell is None
                ):
                    continue

                window_start = _as_utc(row.window_start)
                window_end = _as_utc(row.window_end)
                event_count = int(row.event_count)

                history = _baseline_history(
                    cur, row.grid_cell, window_start, baseline_windows
                )
                baseline: Baseline = compute_baseline(
                    history,
                    event_count,
                    min_samples=min_baseline_samples,
                    max_samples=baseline_windows,
                )
                hotspot = is_hotspot(
                    event_count,
                    None if row.max_magnitude is None else float(row.max_magnitude),
                    min_events=hotspot_min_events,
                    min_magnitude=hotspot_min_magnitude,
                )

                cur.execute(
                    REGIONAL_UPSERT,
                    (
                        window_start,
                        row.grid_cell,
                        event_count,
                        None if row.avg_magnitude is None else float(row.avg_magnitude),
                        None if row.max_magnitude is None else float(row.max_magnitude),
                        baseline.z_score,
                        baseline.samples,
                        hotspot,
                    ),
                )
                written += 1

                if baseline.z_score is not None and baseline.z_score >= z_threshold:
                    severity = (
                        "CRITICAL"
                        if baseline.z_score >= z_threshold * 2
                        else "WARNING"
                    )
                    alerts.append(
                        _alert_row(
                            alert_type="REGIONAL_ACTIVITY_SPIKE",
                            grid_cell=row.grid_cell,
                            window_start=window_start,
                            window_end=window_end,
                            severity=severity,
                            description=describe_anomaly(
                                grid_cell=row.grid_cell,
                                window_end=window_end,
                                event_count=event_count,
                                baseline=baseline,
                                threshold=z_threshold,
                            ),
                            magnitude=(
                                None
                                if row.max_magnitude is None
                                else float(row.max_magnitude)
                            ),
                            anomaly_score=baseline.z_score,
                        )
                    )

                if hotspot:
                    alerts.append(
                        _alert_row(
                            alert_type="SEISMIC_HOTSPOT",
                            grid_cell=row.grid_cell,
                            window_start=window_start,
                            window_end=window_end,
                            severity="INFO",
                            description=describe_hotspot(
                                grid_cell=row.grid_cell,
                                window_end=window_end,
                                event_count=event_count,
                                max_magnitude=(
                                    None
                                    if row.max_magnitude is None
                                    else float(row.max_magnitude)
                                ),
                                min_events=hotspot_min_events,
                                min_magnitude=hotspot_min_magnitude,
                            ),
                            magnitude=(
                                None
                                if row.max_magnitude is None
                                else float(row.max_magnitude)
                            ),
                            anomaly_score=baseline.z_score,
                        )
                    )

    logger.info(
        "Regional statistics: wrote %d window rows, generated %d alerts",
        written,
        len(alerts),
    )
    if not alerts:
        return

    alert_df = batch_df.sparkSession.createDataFrame(alerts, ALERT_SCHEMA)
    upsert_alerts(alert_df, _epoch_id)
    publish_alerts_to_kafka(alert_df, bootstrap_servers, alerts_topic)
