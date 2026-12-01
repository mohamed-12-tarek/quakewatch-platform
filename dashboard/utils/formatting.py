"""Formatting helpers for the dashboard."""

from __future__ import annotations

import math
from datetime import UTC, datetime
from typing import Any


def number(value: Any, digits: int = 0, suffix: str = "") -> str:
    if value is None:
        return "N/A"
    try:
        numeric = float(value)
    except (TypeError, ValueError):
        return "N/A"
    if not math.isfinite(numeric):
        return "N/A"
    if digits == 0:
        return f"{int(round(numeric)):,}{suffix}"
    return f"{numeric:,.{digits}f}{suffix}"


def magnitude(value: Any) -> str:
    return number(value, 1)


def timestamp(value: Any) -> str:
    if value is None:
        return "N/A"
    if isinstance(value, datetime):
        moment = value
    else:
        try:
            moment = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        except ValueError:
            return str(value)
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=UTC)
    return moment.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S UTC")


def age_seconds(value: Any) -> float | None:
    if not isinstance(value, datetime):
        return None
    if value.tzinfo is None:
        value = value.replace(tzinfo=UTC)
    return (datetime.now(UTC) - value.astimezone(UTC)).total_seconds()


def freshness_label(last_processed: Any) -> tuple[str, str]:
    """Return (label, css_class) for the pipeline freshness indicator."""
    seconds = age_seconds(last_processed)
    if seconds is None:
        return "No processed data yet", "qw-warning"
    if seconds < 0:
        return "Clock skew detected", "qw-warning"
    if seconds <= 600:
        return f"Fresh ({number(seconds)}s behind)", "qw-note"
    return f"Stale ({number(seconds / 60, 1)} min behind)", "qw-critical"
