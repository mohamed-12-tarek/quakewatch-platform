"""Event-time window aggregation by geographic grid cell."""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def window_aggregates(
    df: DataFrame,
    *,
    window_duration: str,
    window_slide: str,
) -> DataFrame:
    """Aggregate a stream that already has an event-time watermark on event_ts."""
    windowed = (
        df.groupBy(
            F.window(F.col("event_ts"), window_duration, window_slide).alias("w"),
            F.col("grid_cell"),
        )
        .agg(
            F.count("*").cast("integer").alias("event_count"),
            F.avg("magnitude").alias("avg_magnitude"),
            F.max("magnitude").alias("max_magnitude"),
            F.avg("depth_km").alias("avg_depth"),
        )
    )
    return windowed.select(
        F.col("w.start").alias("window_start"),
        F.col("w.end").alias("window_end"),
        F.col("grid_cell"),
        F.col("event_count"),
        F.col("avg_magnitude"),
        F.col("max_magnitude"),
        F.col("avg_depth"),
    )
