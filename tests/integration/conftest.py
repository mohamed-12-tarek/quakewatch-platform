"""Integration fixtures: a real PostgreSQL initialised with database/init/*.sql.

Skips cleanly when no database is reachable (set POSTGRES_* to point at one).
Tests TRUNCATE the serving tables, so never point this at real data.
"""

from __future__ import annotations

import os
from pathlib import Path

import pytest

psycopg2 = pytest.importorskip("psycopg2")

ROOT = Path(__file__).resolve().parents[2]
TABLES = [
    "earthquake_events",
    "earthquake_aggregates",
    "earthquake_alerts",
    "regional_statistics",
    "daily_gold",
    "dlq_events",
    "pipeline_metrics",
]


def _connect():
    return psycopg2.connect(
        host=os.environ["POSTGRES_HOST"],
        port=int(os.environ["POSTGRES_PORT"]),
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        connect_timeout=3,
    )


@pytest.fixture(scope="session")
def _db_ready():
    try:
        conn = _connect()
    except psycopg2.OperationalError as exc:
        pytest.skip(f"PostgreSQL not reachable: {exc}")
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute((ROOT / "database/init/001_create_tables.sql").read_text(encoding="utf-8"))
    conn.close()


@pytest.fixture
def pg(_db_ready):
    """Clean tables per test; yields a helper returning query rows."""
    conn = _connect()
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute("TRUNCATE " + ", ".join(TABLES))

    def q(sql, params=()):
        with conn.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchall() if cur.description else []

    q.conn = conn
    yield q
    conn.close()
