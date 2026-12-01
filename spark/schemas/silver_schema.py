"""Explicit schema for the Silver Parquet columns used by the daily batch."""

from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

SILVER_DAILY_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), True),
        StructField("magnitude", DoubleType(), True),
        StructField("place", StringType(), True),
        StructField("longitude", DoubleType(), True),
        StructField("latitude", DoubleType(), True),
        StructField("depth_km", DoubleType(), True),
        StructField("event_type", StringType(), True),
        StructField("status", StringType(), True),
        StructField("source", StringType(), True),
        StructField("event_ts", TimestampType(), True),
        StructField("grid_cell", StringType(), True),
    ]
)
