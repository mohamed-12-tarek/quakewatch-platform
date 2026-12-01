"""Airflow daily Gold analytics DAG for QuakeWatch.

Task sequence: freshness check -> Spark batch on the previous UTC day's Silver
partition -> SQL data-quality checks. The batch and upserts are idempotent for a
given logical date.
"""

from __future__ import annotations

import os
from datetime import UTC, datetime, timedelta

import psycopg2
from docker.types import Mount

try:  # Airflow 3 public SDK; fall back for older installations.
    from airflow.sdk import DAG
except ImportError:  # pragma: no cover - compatibility fallback
    from airflow import DAG

try:
    from airflow.providers.standard.operators.python import PythonOperator
except ImportError:  # pragma: no cover - compatibility fallback
    from airflow.operators.python import PythonOperator

try:
    from airflow.providers.docker.operators.docker import DockerOperator
except ImportError:  # pragma: no cover - provider must be installed
    DockerOperator = None

FRESHNESS_LIMIT_SECONDS = 600

# The batch must process the previous COMPLETED UTC day, whichever Airflow version
# or run type produced the run:
#   * Airflow 2 cron data interval: logical_date is the interval START (already the
#     previous day), data_interval_end is the midnight that fired the run.
#   * Airflow 3 cron trigger timetable: logical_date == data_interval_end == the
#     midnight that fired the run, i.e. `{{ ds }}` would be *today*.
# data_interval_end (falling back to logical_date / run_after for manual runs) is
# the fire time in both cases, so "fire time minus one day" is always yesterday.
# The DAG start_date is UTC, so these values are UTC.
PREVIOUS_UTC_DAY_TEMPLATE = (
    "{% set run_end = data_interval_end or logical_date or run_after %}"
    "{{ (run_end - macros.timedelta(days=1)).strftime('%Y-%m-%d') }}"
)
DATA_LAKE_VOLUME = os.getenv("DATA_LAKE_VOLUME", "quakewatch_data_lake")
SPARK_IMAGE = os.getenv("SPARK_IMAGE", "quakewatch/spark:0.1.0")
DOCKER_URL = os.getenv("DOCKER_URL", "unix://var/run/docker.sock")


def pg_connection():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "quakewatch_db"),
        user=os.getenv("POSTGRES_USER", "quakewatch"),
        password=os.getenv("POSTGRES_PASSWORD", ""),
        connect_timeout=10,
        application_name="quakewatch-airflow",
    )


def freshness_check(**_context) -> None:
    with pg_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT MAX(event_time), MAX(processed_at) FROM earthquake_events")
            newest_event, newest_processed = cur.fetchone()

    if newest_event is None:
        raise ValueError(
            "No events have been ingested yet. The stream must be healthy before "
            "daily Gold analytics can run."
        )

    now = datetime.now(UTC)
    age_seconds = (now - newest_event.astimezone(UTC)).total_seconds()
    if age_seconds > FRESHNESS_LIMIT_SECONDS:
        raise ValueError(
            f"Freshness check failed: newest event is {age_seconds:.0f}s old "
            f"(limit {FRESHNESS_LIMIT_SECONDS}s). Newest processed_at={newest_processed}."
        )


def quality_checks(batch_date: str, **_context) -> None:
    """Validate daily_gold for the same date the Spark batch just wrote."""
    logical_date = batch_date
    checks = [
        (
            "gold_rows_present",
            "SELECT COUNT(*) FROM daily_gold WHERE event_date = %s",
            lambda value: value > 0,
            "daily_gold must contain rows for the logical date",
        ),
        (
            "no_null_grid_keys",
            "SELECT COUNT(*) FROM daily_gold WHERE event_date = %s AND grid_cell IS NULL",
            lambda value: value == 0,
            "grid_cell must never be null",
        ),
        (
            "magnitude_ranges",
            "SELECT COUNT(*) FROM daily_gold WHERE event_date = %s AND ("
            "max_magnitude < -2 OR max_magnitude > 10 OR "
            "min_magnitude < -2 OR min_magnitude > 10)",
            lambda value: value == 0,
            "magnitudes must be within [-2, 10]",
        ),
        (
            "non_negative_counts",
            "SELECT COUNT(*) FROM daily_gold WHERE event_date = %s AND "
            "(total_events < 0 OR total_alerts < 0)",
            lambda value: value == 0,
            "event/alert counts must be non-negative",
        ),
        (
            "duplicate_keys",
            "SELECT COUNT(*) FROM ("
            "SELECT event_date, grid_cell FROM daily_gold WHERE event_date = %s "
            "GROUP BY event_date, grid_cell HAVING COUNT(*) > 1) duplicates",
            lambda value: value == 0,
            "daily_gold keys must be unique",
        ),
    ]

    failures: list[str] = []
    with pg_connection() as conn:
        with conn.cursor() as cur:
            for name, sql, predicate, message in checks:
                cur.execute(sql, (logical_date,))
                value = cur.fetchone()[0]
                if not predicate(value):
                    failures.append(f"{name}: {message} (observed={value})")

    if failures:
        raise ValueError("Data quality checks failed: " + "; ".join(failures))


default_args = {
    "owner": "quakewatch",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "email_on_failure": False,
}

with DAG(
    dag_id="quakewatch_daily_analytics",
    description="Daily Gold analytics from the previous UTC day's Silver Parquet",
    start_date=datetime(2026, 11, 1, tzinfo=UTC),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["quakewatch", "batch", "gold"],
) as dag:
    freshness = PythonOperator(
        task_id="freshness_check",
        python_callable=freshness_check,
    )

    if DockerOperator is None:
        raise ImportError(
            "apache-airflow-providers-docker is required for the Spark batch task"
        )

    spark_batch = DockerOperator(
        task_id="run_spark_daily_batch",
        image=SPARK_IMAGE,
        command=[
            "/opt/spark/bin/spark-submit",
            "--master",
            "local[2]",
            "--driver-memory",
            os.getenv("SPARK_DRIVER_MEMORY", "768m"),
            "/opt/quakewatch/spark/jobs/daily_batch.py",
            "--date",
            PREVIOUS_UTC_DAY_TEMPLATE,
        ],
        docker_url=DOCKER_URL,
        network_mode="quakewatch_net",
        mounts=[
            Mount(source=DATA_LAKE_VOLUME, target="/data_lake", type="volume"),
        ],
        environment={
            "POSTGRES_HOST": os.getenv("POSTGRES_HOST", "postgres"),
            "POSTGRES_PORT": os.getenv("POSTGRES_PORT", "5432"),
            "POSTGRES_DB": os.getenv("POSTGRES_DB", "quakewatch_db"),
            "POSTGRES_USER": os.getenv("POSTGRES_USER", "quakewatch"),
            "POSTGRES_PASSWORD": os.getenv("POSTGRES_PASSWORD", ""),
            "DATA_LAKE_ROOT": "/data_lake",
        },
        auto_remove="success",
        mount_tmp_dir=False,
        force_pull=False,
        execution_timeout=timedelta(minutes=30),
        do_xcom_push=False,
    )

    quality = PythonOperator(
        task_id="sql_quality_checks",
        python_callable=quality_checks,
        op_kwargs={"batch_date": PREVIOUS_UTC_DAY_TEMPLATE},
    )

    freshness >> spark_batch >> quality
