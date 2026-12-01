"""Typed cleaning, derived columns, and validation for the streaming path."""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from spark.transformations.geospatial import grid_cell_column

# Canonical timestamps are ISO-8601 UTC with milliseconds and a trailing Z.
# The alternates keep the stream tolerant of equivalent ISO forms.
TIMESTAMP_FORMATS = (
    "yyyy-MM-dd'T'HH:mm:ss.SSSXXX",
    "yyyy-MM-dd'T'HH:mm:ssXXX",
    "yyyy-MM-dd HH:mm:ss",
)


def parse_timestamp(column: str) -> Column:
    """Parse a timestamp without ANSI-mode failures; invalid input becomes null."""
    return F.coalesce(
        *[F.try_to_timestamp(F.col(column), F.lit(fmt)) for fmt in TIMESTAMP_FORMATS]
    )


def add_derived_columns(df: DataFrame, grid_precision: int) -> DataFrame:
    return (
        df.withColumn("event_id", F.trim(F.col("event_id")))
        .withColumn("event_ts", parse_timestamp("event_time"))
        .withColumn(
            "ingest_ts",
            F.coalesce(parse_timestamp("ingest_time"), F.current_timestamp()),
        )
        .withColumn("event_date", F.to_date(F.col("event_ts")))
        .withColumn("event_hour", F.date_trunc("hour", F.col("event_ts")))
        .withColumn("grid_cell", grid_cell_column(grid_precision))
    )


def add_bronze_partition_date(df: DataFrame) -> DataFrame:
    """Bronze keeps everything that parsed; invalid rows fall back to today."""
    return df.withColumn(
        "event_date", F.coalesce(F.to_date(F.col("event_ts")), F.current_date())
    )


def valid_event_condition() -> Column:
    condition = (
        F.col("event_id").isNotNull()
        & (F.length(F.trim(F.col("event_id"))) > 0)
        & F.col("magnitude").isNotNull()
        & ~F.isnan(F.col("magnitude"))
        & F.col("longitude").isNotNull()
        & F.col("longitude").between(-180.0, 180.0)
        & F.col("latitude").isNotNull()
        & F.col("latitude").between(-90.0, 90.0)
        & F.col("event_ts").isNotNull()
        & F.col("source").isNotNull()
        & (F.length(F.trim(F.col("source"))) > 0)
        & (F.col("depth_km").isNull() | (F.col("depth_km") >= 0))
    )
    return F.coalesce(condition, F.lit(False))


def invalid_reason_expression() -> Column:
    return (
        F.when(
            F.col("event_id").isNull() | (F.length(F.trim(F.col("event_id"))) == 0),
            F.lit("missing_or_blank_event_id"),
        )
        .when(F.col("magnitude").isNull(), F.lit("missing_magnitude"))
        .when(F.isnan(F.col("magnitude")), F.lit("non_finite_magnitude"))
        .when(
            F.col("longitude").isNull() | ~F.col("longitude").between(-180.0, 180.0),
            F.lit("longitude_out_of_range"),
        )
        .when(
            F.col("latitude").isNull() | ~F.col("latitude").between(-90.0, 90.0),
            F.lit("latitude_out_of_range"),
        )
        .when(F.col("event_ts").isNull(), F.lit("invalid_event_time"))
        .when(
            F.col("source").isNull() | (F.length(F.trim(F.col("source"))) == 0),
            F.lit("missing_source"),
        )
        .when(F.col("depth_km").isNotNull() & (F.col("depth_km") < 0), F.lit("negative_depth"))
        .otherwise(F.lit("unknown_validation_failure"))
    )


def split_valid_invalid(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    valid_condition = valid_event_condition()
    valid = df.filter(valid_condition)
    invalid = df.filter(~valid_condition).withColumn(
        "error_reason", invalid_reason_expression()
    )
    return valid, invalid
