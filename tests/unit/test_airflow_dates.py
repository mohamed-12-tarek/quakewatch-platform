"""The Airflow batch must always process the previous COMPLETED UTC day.

The template is extracted from the DAG source with `ast`, so this runs without
Airflow installed and still guards the real string the DAG uses.
"""

from __future__ import annotations

import ast
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import jinja2
import pytest

DAG_FILE = Path(__file__).resolve().parents[2] / "airflow/dags/quakewatch_daily_analytics.py"


def _template() -> str:
    for node in ast.parse(DAG_FILE.read_text(encoding="utf-8")).body:
        if isinstance(node, ast.Assign) and any(
            getattr(t, "id", None) == "PREVIOUS_UTC_DAY_TEMPLATE" for t in node.targets
        ):
            return ast.literal_eval(node.value)
    raise AssertionError("PREVIOUS_UTC_DAY_TEMPLATE not found in DAG file")


def _render(**context) -> str:
    # Airflow renders with StrictUndefined: referencing an undefined name raises.
    env = jinja2.Environment(undefined=jinja2.StrictUndefined)
    macros = SimpleNamespace(timedelta=timedelta)
    return env.from_string(_template()).render(macros=macros, **context)


def utc(*args) -> datetime:
    return datetime(*args, tzinfo=UTC)


@pytest.mark.parametrize(
    ("label", "context", "expected"),
    [
        (
            "Airflow 2 cron data interval (logical_date = interval start)",
            {
                "data_interval_start": utc(2026, 11, 29),
                "data_interval_end": utc(2026, 11, 30),
                "logical_date": utc(2026, 11, 29),
            },
            "2026-11-29",
        ),
        (
            "Airflow 3 cron trigger (logical_date = fire time = today 00:00)",
            {
                "data_interval_start": utc(2026, 11, 30),
                "data_interval_end": utc(2026, 11, 30),
                "logical_date": utc(2026, 11, 30),
            },
            "2026-11-29",
        ),
        (
            "Airflow 3 manual run without a data interval or logical date",
            {
                "data_interval_start": None,
                "data_interval_end": None,
                "logical_date": None,
                "run_after": utc(2026, 11, 30, 12, 30),
            },
            "2026-11-29",
        ),
        (
            "month boundary",
            {
                "data_interval_start": utc(2026, 12, 1),
                "data_interval_end": utc(2026, 12, 1),
                "logical_date": utc(2026, 12, 1),
            },
            "2026-11-30",
        ),
    ],
)
def test_batch_date_is_the_previous_completed_utc_day(label, context, expected):
    assert _render(**context) == expected, label


def test_both_dag_tasks_use_the_same_date_expression():
    """The SQL quality checks must validate the date the Spark batch wrote."""
    source = DAG_FILE.read_text(encoding="utf-8")
    assert source.count("PREVIOUS_UTC_DAY_TEMPLATE") >= 3  # definition + batch + checks
    # `ds` is the interval start on Airflow 2 but today on Airflow 3: never use it as a
    # string literal. (Comments are ignored because we inspect string constants only.)
    literals = [
        node.value
        for node in ast.walk(ast.parse(source))
        if isinstance(node, ast.Constant) and isinstance(node.value, str)
    ]
    assert not any("{{ ds }}" in text for text in literals)
