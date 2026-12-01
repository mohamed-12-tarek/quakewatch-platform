"""QuakeWatch Spark Structured Streaming job.

Reads quake.raw with an explicit schema, validates and enriches events, writes
Bronze/Silver Parquet, upserts PostgreSQL aggregates/events/alerts, publishes
alerts and DLQ records to Kafka. Each query owns a distinct checkpoint.
"""

from __future__ import annotations

import logging
import sys
from functools import partial

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from spark.schemas.earthquake_schema import EVENT_SCHEMA
from spark.transformations.aggregations import window_aggregates
from spark.transformations.cleaning import (
    add_bronze_partition_date,
    add_derived_columns,
    split_valid_invalid,
)
from spark.transformations.deduplication import deduplicate_events
from spark.transformations.intelligence import build_event_alerts
from spark.utils.checkpoint_utils import checkpoint_path
from spark.utils.config import Settings
from spark.utils.kafka_utils import parse_kafka_stream
from spark.utils.postgres_utils import (
    publish_dlq_to_kafka,
    upsert_aggregates,
    upsert_events,
    write_alerts_and_publish,
)
from spark.utils.regional_stats import write_regional_statistics

logger = logging.getLogger("quakewatch.spark")


def build_spark() -> SparkSession:
    spark = (
        SparkSession.builder.appName("QuakeWatchStreaming")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.streaming.stopGracefullyOnShutdown", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def read_raw_stream(spark: SparkSession, settings: Settings) -> DataFrame:
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", settings.kafka_bootstrap_servers)
        .option("subscribe", settings.raw_topic)
        .option("startingOffsets", settings.kafka_starting_offsets)
        .option("failOnDataLoss", "false")
        .option("maxOffsetsPerTrigger", settings.kafka_max_offsets_per_trigger)
        .load()
    )


def build_dlq_stream(malformed: DataFrame, invalid: DataFrame) -> DataFrame:
    """Build DLQ envelopes whose IDs come from the source Kafka record.

    One Kafka record yields at most one DLQ row per reason, so replays and
    restarts cannot create duplicate ``dlq_events`` rows. No wall-clock value
    feeds the ID (``current_timestamp()`` would differ on every replay).
    """
    kafka_cols = ["kafka_topic", "kafka_partition", "kafka_offset", "kafka_timestamp"]

    malformed_envelope = malformed.select(
        F.lit(None).cast("string").alias("event_id"),
        F.col("raw_value").alias("payload"),
        F.lit("invalid_json").alias("error_reason"),
        F.lit("USGS").alias("source"),
        F.col("kafka_timestamp").alias("ingest_ts"),
        *kafka_cols,
    )

    # Keep the original Kafka text verbatim. Rebuilding it from parsed fields would
    # be all-NULL for valid JSON of the wrong shape (e.g. raw GeoJSON), which hides
    # exactly what needs debugging.
    invalid_envelope = invalid.select(
        F.col("event_id"),
        F.coalesce(
            F.col("raw_value"),
            F.to_json(
                F.struct(
                    "event_id",
                    "magnitude",
                    "place",
                    "longitude",
                    "latitude",
                    "depth_km",
                    "event_time",
                    "event_type",
                    "status",
                    "source",
                    "ingest_time",
                )
            ),
        ).alias("payload"),
        F.col("error_reason"),
        F.coalesce(F.col("source"), F.lit("USGS")).alias("source"),
        F.col("ingest_ts"),
        *kafka_cols,
    )

    dlq = malformed_envelope.unionByName(invalid_envelope)
    return dlq.withColumn(
        "ingest_time",
        F.date_format(F.col("ingest_ts"), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"),
    ).withColumn(
        "dlq_id",
        F.substring(
            F.sha2(
                F.concat_ws(
                    ":",
                    F.col("kafka_topic"),
                    F.col("kafka_partition").cast("string"),
                    F.col("kafka_offset").cast("string"),
                    F.date_format(F.col("kafka_timestamp"), "yyyy-MM-dd'T'HH:mm:ss.SSS"),
                    F.col("error_reason"),
                ),
                256,
            ),
            1,
            32,
        ),
    )


def start_query(
    df: DataFrame,
    *,
    name: str,
    checkpoint: str,
    path: str,
    trigger_interval: str,
    partition_by: list[str] | None = None,
) -> None:
    writer = (
        df.writeStream.format("parquet")
        .option("path", path)
        .option("checkpointLocation", checkpoint)
        .outputMode("append")
        .queryName(name)
        .trigger(processingTime=trigger_interval)
    )
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    query = writer.start()
    logger.info("Started %s (id=%s) -> %s", name, query.id, path)


def start_foreach_batch_query(
    df: DataFrame,
    *,
    name: str,
    checkpoint: str,
    trigger_interval: str,
    handler,
    output_mode: str = "append",
) -> None:
    query = (
        df.writeStream.foreachBatch(handler)
        .outputMode(output_mode)
        .option("checkpointLocation", checkpoint)
        .queryName(name)
        .trigger(processingTime=trigger_interval)
        .start()
    )
    logger.info("Started %s (id=%s)", name, query.id)


def main() -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        stream=sys.stdout,
    )
    settings = Settings.from_env()
    spark = build_spark()

    raw = read_raw_stream(spark, settings)
    parsed, malformed = parse_kafka_stream(raw, EVENT_SCHEMA)
    enriched = add_derived_columns(parsed, settings.grid_precision)
    bronze = add_bronze_partition_date(enriched)
    valid, invalid = split_valid_invalid(enriched)
    silver = deduplicate_events(valid, settings.dedup_watermark)

    cp = partial(checkpoint_path, settings.checkpoint_root)

    start_query(
        bronze,
        name="bronze_writer",
        checkpoint=cp("bronze"),
        path=f"{settings.data_lake_root.rstrip('/')}/bronze",
        trigger_interval=settings.trigger_interval,
        partition_by=["event_date"],
    )

    start_query(
        silver,
        name="silver_writer",
        checkpoint=cp("silver"),
        path=f"{settings.data_lake_root.rstrip('/')}/silver",
        trigger_interval=settings.trigger_interval,
        partition_by=["event_date"],
    )

    start_foreach_batch_query(
        silver,
        name="serving_events_writer",
        checkpoint=cp("serving"),
        trigger_interval=settings.trigger_interval,
        handler=upsert_events,
    )

    aggregates = window_aggregates(
        silver,
        window_duration=settings.window_duration,
        window_slide=settings.window_slide,
    )
    start_foreach_batch_query(
        aggregates,
        name="aggregates_writer",
        checkpoint=cp("aggregates"),
        trigger_interval=settings.trigger_interval,
        handler=upsert_aggregates,
        # Update mode keeps serving aggregates timely; upserts are idempotent.
        output_mode="update",
    )

    # Regional intelligence uses its own short watermark and tumbling windows so
    # closed windows are evaluated once, ~10 minutes after the window ends.
    regional_base = deduplicate_events(valid, settings.regional_watermark)
    regional_windows = window_aggregates(
        regional_base,
        window_duration=settings.regional_window_duration,
        window_slide=settings.regional_window_duration,
    )
    start_foreach_batch_query(
        regional_windows,
        name="regional_statistics_writer",
        checkpoint=cp("regional_statistics"),
        trigger_interval=settings.trigger_interval,
        handler=partial(
            write_regional_statistics,
            min_baseline_samples=settings.anomaly_min_baseline_samples,
            baseline_windows=settings.anomaly_baseline_windows,
            z_threshold=settings.anomaly_z_threshold,
            hotspot_min_events=settings.hotspot_min_events,
            hotspot_min_magnitude=settings.hotspot_min_magnitude,
            bootstrap_servers=settings.kafka_bootstrap_servers,
            alerts_topic=settings.alerts_topic,
        ),
    )

    alerts = build_event_alerts(
        silver,
        strong_magnitude=settings.strong_event_magnitude,
        major_magnitude=settings.major_event_magnitude,
    )
    start_foreach_batch_query(
        alerts,
        name="alerts_writer",
        checkpoint=cp("alerts"),
        trigger_interval=settings.trigger_interval,
        handler=partial(
            write_alerts_and_publish,
            bootstrap_servers=settings.kafka_bootstrap_servers,
            topic=settings.alerts_topic,
        ),
    )

    dlq = build_dlq_stream(malformed, invalid)
    start_foreach_batch_query(
        dlq,
        name="dlq_writer",
        checkpoint=cp("dlq"),
        trigger_interval=settings.trigger_interval,
        handler=partial(
            publish_dlq_to_kafka,
            bootstrap_servers=settings.kafka_bootstrap_servers,
            topic=settings.dlq_topic,
        ),
    )

    logger.info("All streaming queries started; awaiting termination")
    spark.streams.awaitAnyTermination()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
