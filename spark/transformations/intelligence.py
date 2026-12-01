"""Deterministic analytical alert rules (event-level).

These are project rules, not official earthquake hazard classifications.
Regional anomaly/hotspot rules are added in Phase 4.
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def deterministic_event_alert_id(alert_type_column: str = "alert_type") -> F.Column:
    return F.substring(
        F.sha2(F.concat_ws(":", F.col(alert_type_column), F.col("event_id")), 256), 1, 32
    )


def build_event_alerts(
    df: DataFrame,
    *,
    strong_magnitude: float,
    major_magnitude: float,
) -> DataFrame:
    alert_type = (
        F.when(F.col("magnitude") >= major_magnitude, F.lit("MAJOR_EARTHQUAKE"))
        .when(F.col("magnitude") >= strong_magnitude, F.lit("STRONG_EARTHQUAKE"))
        .otherwise(F.lit(None).cast("string"))
    )
    threshold = (
        F.when(F.col("magnitude") >= major_magnitude, F.lit(major_magnitude))
        .otherwise(F.lit(strong_magnitude))
    )

    alerts = (
        df.withColumn("alert_type", alert_type)
        .filter(F.col("alert_type").isNotNull())
        .withColumn(
            "severity",
            F.when(F.col("alert_type") == F.lit("MAJOR_EARTHQUAKE"), F.lit("CRITICAL")).otherwise(
                F.lit("WARNING")
            ),
        )
        .withColumn(
            "description",
            F.format_string(
                "Magnitude %.1f at %s. Rule: %s (threshold >= %.1f). "
                "Analytical rule, not an official hazard classification.",
                F.col("magnitude"),
                F.coalesce(F.col("place"), F.lit("unknown location")),
                F.col("alert_type"),
                threshold,
            ),
        )
        .withColumn("detected_at", F.col("event_ts"))
        .withColumn("alert_id", deterministic_event_alert_id())
    )

    return alerts.select(
        "alert_id",
        "event_id",
        "grid_cell",
        "alert_type",
        "severity",
        "description",
        "magnitude",
        F.lit(None).cast("double").alias("anomaly_score"),
        "detected_at",
    )
