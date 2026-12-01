"""Optional Airflow health DAG: records real freshness metrics every 15 minutes."""

from __future__ import annotations

import json
import os
from datetime import UTC, datetime, timedelta

import psycopg2

try:  # Airflow 3 public SDK; fall back for older installations.
    from airflow.sdk import DAG
except ImportError:  # pragma: no cover - compatibility fallback
    from airflow import DAG

try:
    from airflow.providers.standard.operators.python import PythonOperator
except ImportError:  # pragma: no cover - compatibility fallback
    from airflow.operators.python import PythonOperator

STALE_LIMIT_SECONDS = 1800


def pg_connection():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "quakewatch_db"),
        user=os.getenv("POSTGRES_USER", "quakewatch"),
        password=os.getenv("POSTGRES_PASSWORD", ""),
        connect_timeout=10,
        application_name="quakewatch-airflow-health",
    )


def record_freshness_metrics(**_context) -> None:
    with pg_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT MAX(event_time), MAX(processed_at), COUNT(*) FROM earthquake_events")
            newest_event, newest_processed, stored_events = cur.fetchone()

            now = datetime.now(UTC)
            if newest_event is None:
                freshness_seconds = None
            else:
                freshness_seconds = (
                    now - newest_event.astimezone(UTC)
                ).total_seconds()

            details = {
                "newest_event_time": newest_event.isoformat() if newest_event else None,
                "newest_processed_at": newest_processed.isoformat() if newest_processed else None,
            }
            cur.execute(
                "INSERT INTO pipeline_metrics "
                "(component, metric_name, metric_value, details) VALUES (%s, %s, %s, %s::jsonb)",
                ("pipeline", "freshness_seconds", freshness_seconds, json.dumps(details)),
            )
            cur.execute(
                "INSERT INTO pipeline_metrics "
                "(component, metric_name, metric_value, details) VALUES (%s, %s, %s, %s::jsonb)",
                ("postgres", "stored_events", float(stored_events), json.dumps(details)),
            )

    if freshness_seconds is None:
        raise ValueError("No events have been ingested yet")
    if freshness_seconds > STALE_LIMIT_SECONDS:
        raise ValueError(
            f"Pipeline appears stale: newest event is {freshness_seconds:.0f}s old "
            f"(limit {STALE_LIMIT_SECONDS}s)"
        )


with DAG(
    dag_id="quakewatch_health_monitor",
    description="Record pipeline freshness and stored-event metrics every 15 minutes",
    start_date=datetime(2026, 11, 1, tzinfo=UTC),
    schedule="*/15 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "quakewatch",
        "retries": 1,
        "retry_delay": timedelta(minutes=1),
        "email_on_failure": False,
    },
    tags=["quakewatch", "health", "metrics"],
) as dag:
    PythonOperator(
        task_id="record_freshness_metrics",
        python_callable=record_freshness_metrics,
    )
