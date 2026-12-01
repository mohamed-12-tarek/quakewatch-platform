"""PostgreSQL-only data access for the QuakeWatch dashboard.

All SQL is parameterized. Queries are cached with a short TTL and degrade to an
empty DataFrame plus an error message when PostgreSQL is unavailable.
"""

from __future__ import annotations

import os
from collections.abc import Sequence
from typing import Any

import pandas as pd
import psycopg2
import streamlit as st

CACHE_TTL_SECONDS = int(os.getenv("DASHBOARD_CACHE_TTL_SECONDS", "8"))
REFRESH_SECONDS = int(os.getenv("DASHBOARD_REFRESH_SECONDS", "10"))


def _connect():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "quakewatch_db"),
        user=os.getenv("POSTGRES_USER", "quakewatch"),
        password=os.getenv("POSTGRES_PASSWORD", ""),
        connect_timeout=5,
        application_name="quakewatch-dashboard",
        options="-c statement_timeout=5000",
    )


@st.cache_data(ttl=CACHE_TTL_SECONDS, show_spinner=False)
def query_df(sql: str, params: Sequence[Any] = ()) -> tuple[pd.DataFrame, str | None]:
    """Run a parameterized SELECT and return (dataframe, error_message)."""
    try:
        with _connect() as conn:
            with conn.cursor() as cur:
                cur.execute(sql, tuple(params))
                if cur.description is None:
                    return pd.DataFrame(), None
                rows = cur.fetchall()
                columns = [description[0] for description in cur.description]
        return pd.DataFrame(rows, columns=columns), None
    except Exception as exc:  # noqa: BLE001 - surface outage in the UI
        return pd.DataFrame(), str(exc)


def query_scalar(sql: str, params: Sequence[Any] = ()) -> tuple[Any, str | None]:
    df, error = query_df(sql, params)
    if error or df.empty:
        return None, error
    return df.iloc[0, 0], None


def database_health() -> tuple[bool, str | None]:
    value, error = query_scalar("SELECT 1")
    return (error is None and value == 1), error
