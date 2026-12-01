"""Run the DAG's real freshness and SQL quality checks against PostgreSQL.

The functions are extracted from the DAG source (no Airflow install needed).
"""

from __future__ import annotations

import ast
import os
from datetime import UTC, date, datetime
from pathlib import Path

import psycopg2
import pytest

pytestmark = pytest.mark.integration
DAG_FILE = Path(__file__).resolve().parents[2] / "airflow/dags/quakewatch_daily_analytics.py"


@pytest.fixture(scope="module")
def dag_funcs():
    tree = ast.parse(DAG_FILE.read_text(encoding="utf-8"))
    keep = [
        n for n in tree.body
        if (isinstance(n, ast.FunctionDef) and n.name in {"pg_connection", "freshness_check", "quality_checks"})
        or (isinstance(n, ast.Assign) and getattr(n.targets[0], "id", "") == "FRESHNESS_LIMIT_SECONDS")
    ]  # fmt: skip
    namespace = {"os": os, "psycopg2": psycopg2, "datetime": datetime, "UTC": UTC, "timezone": UTC}
    exec(compile(ast.Module(keep, []), str(DAG_FILE), "exec"), namespace)  # noqa: S102
    return namespace


def insert_event(pg, minutes_ago):
    pg(
        "INSERT INTO earthquake_events (event_id,magnitude,longitude,latitude,event_time,source,ingest_time) "
        "VALUES ('e', 3, 1, 1, NOW() - %s * INTERVAL '1 minute', 'USGS', NOW())",
        (minutes_ago,),
    )


def test_freshness_distinguishes_no_data_from_stale_from_fresh(pg, dag_funcs):
    check = dag_funcs["freshness_check"]
    with pytest.raises(ValueError, match="No events have been ingested"):
        check()
    insert_event(pg, 30)
    with pytest.raises(ValueError, match="Freshness check failed"):
        check()
    pg("TRUNCATE earthquake_events")
    insert_event(pg, 2)
    check()  # newest event is 2 minutes old: passes the 10 minute limit


def gold(pg, day, cell="1.0_1.0", total=5, mx=4.0, mn=1.0, alerts=0):
    pg(
        "INSERT INTO daily_gold (event_date,grid_cell,total_events,avg_magnitude,max_magnitude,min_magnitude,total_alerts) "
        "VALUES (%s,%s,%s,2.5,%s,%s,%s)",
        (day, cell, total, mx, mn, alerts),
    )


def test_quality_checks_pass_on_valid_gold_for_the_batch_date(pg, dag_funcs):
    gold(pg, date(2026, 11, 29))
    dag_funcs["quality_checks"]("2026-11-29")


def test_quality_checks_fail_when_gold_is_missing_for_that_date(pg, dag_funcs):
    gold(pg, date(2026, 11, 28))  # a different day must not satisfy the check
    with pytest.raises(ValueError, match="gold_rows_present"):
        dag_funcs["quality_checks"]("2026-11-29")


def test_quality_checks_reject_impossible_magnitudes(pg, dag_funcs):
    gold(pg, date(2026, 11, 29), mx=42.0)
    with pytest.raises(ValueError, match="magnitude_ranges"):
        dag_funcs["quality_checks"]("2026-11-29")


def test_rerunning_gold_for_a_day_cannot_duplicate_keys(pg):
    gold(pg, date(2026, 11, 29))
    with pytest.raises(psycopg2.errors.UniqueViolation):
        gold(pg, date(2026, 11, 29))
    assert pg("SELECT COUNT(*) FROM daily_gold") == [(1,)]
