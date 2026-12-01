"""Explicit schema for alert rows created on the driver (regional rules)."""

from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

ALERT_SCHEMA = StructType(
    [
        StructField("alert_id", StringType(), False),
        StructField("event_id", StringType(), True),
        StructField("grid_cell", StringType(), True),
        StructField("alert_type", StringType(), False),
        StructField("severity", StringType(), True),
        StructField("description", StringType(), False),
        StructField("magnitude", DoubleType(), True),
        StructField("anomaly_score", DoubleType(), True),
        StructField("detected_at", TimestampType(), False),
    ]
)
