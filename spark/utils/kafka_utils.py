"""Spark Kafka helpers: explicit parsing, validation, and DLQ envelopes."""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructType


def parse_kafka_stream(raw: DataFrame, schema: StructType) -> tuple[DataFrame, DataFrame]:
    """Parse Kafka values with an explicit schema.

    Returns (parsed_rows, malformed_rows). Rows that are not a valid JSON document
    are preserved verbatim for the DLQ instead of dropped.

    Do not rely on ``from_json`` returning NULL for bad input: on Spark 4.x it
    returns a struct whose fields are all NULL (verified on 4.3.0), which would
    reach the DLQ with the wrong reason and without the original payload.
    ``try_parse_json`` is NULL for anything that is not valid JSON.
    """
    parsed = raw.select(
        F.col("value").cast(StringType()).alias("raw_value"),
        F.from_json(F.col("value").cast(StringType()), schema).alias("event"),
        F.try_parse_json(F.col("value").cast(StringType())).isNotNull().alias("is_json"),
        F.col("key").cast(StringType()).alias("kafka_key"),
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
    )

    malformed = parsed.filter(~F.col("is_json") | F.col("event").isNull()).select(
        "raw_value",
        "kafka_key",
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
        "kafka_timestamp",
    )

    good = parsed.filter(F.col("is_json") & F.col("event").isNotNull()).select(
        "raw_value",
        "kafka_key",
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
        "kafka_timestamp",
        "event.*",
    )
    return good, malformed
