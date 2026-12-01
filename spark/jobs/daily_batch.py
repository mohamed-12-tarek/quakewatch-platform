"""Daily Gold batch job: previous UTC day's Silver -> Gold Parquet + daily_gold.

Triggered by Airflow for a logical date. Re-running the same date replaces that
date's Gold Parquet partition and upserts the same PostgreSQL keys, so it is
idempotent.
"""

from __future__ import annotations

import argparse
import os
import sys
from datetime import date, datetime, timedelta

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from spark.schemas.silver_schema import SILVER_DAILY_SCHEMA


def parse_logical_date(value: str) -> date:
    try:
        return datetime.strptime(value, "%Y-%m-%d").date()
    except ValueError as exc:
        raise SystemExit(f"--date must be YYYY-MM-DD, got {value!r}") from exc


def pg_connection():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "quakewatch_db"),
        user=os.getenv("POSTGRES_USER", "quakewatch"),
        password=os.getenv("POSTGRES_PASSWORD", ""),
        connect_timeout=10,
        application_name="quakewatch-daily-batch",
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="QuakeWatch daily Gold batch")
    parser.add_argument("--date", required=True, help="UTC logical date (YYYY-MM-DD)")
    args = parser.parse_args(argv)

    logical_date = parse_logical_date(args.date)
    next_date = logical_date + timedelta(days=1)
    data_lake_root = os.getenv("DATA_LAKE_ROOT", "/data_lake").rstrip("/")
    silver_path = f"{data_lake_root}/silver/event_date={logical_date.isoformat()}"
    gold_path = f"{data_lake_root}/gold/event_date={logical_date.isoformat()}"

    if not os.path.isdir(silver_path):
        print(f"ERROR: expected Silver partition does not exist: {silver_path}", file=sys.stderr)
        return 2

    spark = (
        SparkSession.builder.appName("QuakeWatchDailyGold")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    silver = spark.read.schema(SILVER_DAILY_SCHEMA).parquet(silver_path)
    row_count = silver.count()
    if row_count == 0:
        print(f"ERROR: Silver partition is empty: {silver_path}", file=sys.stderr)
        return 3

    gold = silver.groupBy("grid_cell").agg(
        F.count("*").cast("long").alias("total_events"),
        F.avg("magnitude").alias("avg_magnitude"),
        F.max("magnitude").alias("max_magnitude"),
        F.min("magnitude").alias("min_magnitude"),
    )

    jdbc_url = (
        f"jdbc:postgresql://{os.getenv('POSTGRES_HOST', 'postgres')}:"
        f"{os.getenv('POSTGRES_PORT', '5432')}/{os.getenv('POSTGRES_DB', 'quakewatch_db')}"
    )
    alerts_query = (
        "SELECT grid_cell, COUNT(*) AS total_alerts "
        "FROM earthquake_alerts "
        f"WHERE detected_at >= TIMESTAMPTZ '{logical_date.isoformat()} 00:00:00+00' "
        f"AND detected_at < TIMESTAMPTZ '{next_date.isoformat()} 00:00:00+00' "
        "AND grid_cell IS NOT NULL GROUP BY grid_cell"
    )
    alerts = (
        spark.read.format("jdbc")
        .option("url", jdbc_url)
        .option("dbtable", f"({alerts_query}) alerts")
        .option("user", os.getenv("POSTGRES_USER", "quakewatch"))
        .option("password", os.getenv("POSTGRES_PASSWORD", ""))
        .option("driver", "org.postgresql.Driver")
        .load()
    )

    gold = (
        gold.join(alerts, "grid_cell", "left")
        .fillna({"total_alerts": 0})
        .withColumn("event_date", F.lit(logical_date.isoformat()).cast("date"))
        .withColumn("generated_at", F.current_timestamp())
    )

    gold.write.mode("overwrite").parquet(gold_path)
    print(f"Wrote Gold partition: {gold_path} ({row_count} Silver rows)")

    rows = gold.select(
        "event_date",
        "grid_cell",
        "total_events",
        "avg_magnitude",
        "max_magnitude",
        "min_magnitude",
        "total_alerts",
        "generated_at",
    ).collect()
    values = [
        (
            row.event_date,
            row.grid_cell,
            int(row.total_events),
            row.avg_magnitude,
            row.max_magnitude,
            row.min_magnitude,
            int(row.total_alerts),
            row.generated_at,
        )
        for row in rows
        if row.grid_cell is not None
    ]

    sql = """
        INSERT INTO daily_gold (
            event_date, grid_cell, total_events, avg_magnitude, max_magnitude,
            min_magnitude, total_alerts, generated_at
        ) VALUES %s
        ON CONFLICT (event_date, grid_cell) DO UPDATE SET
            total_events = EXCLUDED.total_events,
            avg_magnitude = EXCLUDED.avg_magnitude,
            max_magnitude = EXCLUDED.max_magnitude,
            min_magnitude = EXCLUDED.min_magnitude,
            total_alerts = EXCLUDED.total_alerts,
            generated_at = EXCLUDED.generated_at
    """
    with pg_connection() as conn:
        with conn.cursor() as cur:
            execute_values(cur, sql, values, page_size=500)

    print(f"Upserted {len(values)} rows into daily_gold for {logical_date.isoformat()}")
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
