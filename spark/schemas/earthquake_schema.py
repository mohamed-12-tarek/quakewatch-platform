"""Explicit schema for the canonical event read from Kafka.

Never infer this schema from the stream. Keep it aligned with
docs/design/data_dictionary.md.
"""

from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
)

EVENT_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), True),
        StructField("magnitude", DoubleType(), True),
        StructField("place", StringType(), True),
        StructField("longitude", DoubleType(), True),
        StructField("latitude", DoubleType(), True),
        StructField("depth_km", DoubleType(), True),
        StructField("event_time", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("status", StringType(), True),
        StructField("source", StringType(), True),
        StructField("ingest_time", StringType(), True),
    ]
)
