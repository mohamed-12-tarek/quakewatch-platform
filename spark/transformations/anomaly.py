
"""Pure, deterministic regional anomaly and hotspot rules.

No Spark or database imports here: these functions are unit-tested directly so
the warm-up, zero-variance, and deterministic-ID rules are verifiable without
a cluster. The streaming job feeds them observed window counts from PostgreSQL.
"""

from __future__ import annotations

import hashlib
import math
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime, timezone


@dataclass(frozen=True)
class Baseline:
    """Outcome of comparing one window against a cell's stored history."""

    samples: int
    mean: float | None
    stddev: float | None
    z_score: float | None
    warming_up: bool
    zero_variance: bool


def compute_baseline(
    history: Iterable[float | int | None],
    current_count: float | int,
    *,
    min_samples: int,
    max_samples: int | None = None,
) -> Baseline:
    """Compute a z-score from previously observed counts for one grid cell.

    Rules (mirrors blueprint section 6.3):
    - no baseline rows -> warming up, no score;
    - fewer than ``min_samples`` (and at least 2) -> warming up, no score;
    - zero/undefined standard deviation -> no score, never divide by zero;
    - otherwise ``z = (current_count - mean) / sample_stddev``.

    The baseline is a sample, so the sample standard deviation (n - 1) is used.
    """
    values = [
        float(value)
        for value in history
        if value is not None and math.isfinite(float(value))
    ]
    if max_samples is not None and max_samples > 0:
        values = values[-max_samples:]

    sample_count = len(values)
    if sample_count == 0:
        return Baseline(0, None, None, None, True, False)

    mean = sum(values) / sample_count
    required = max(2, min_samples)
    if sample_count < required:
        return Baseline(sample_count, mean, None, None, True, False)

    variance = sum((value - mean) ** 2 for value in values) / (sample_count - 1)
    stddev = math.sqrt(variance)
    if not math.isfinite(stddev) or stddev <= 0:
        return Baseline(sample_count, mean, stddev, None, False, True)

    z_score = (float(current_count) - mean) / stddev
    return Baseline(sample_count, mean, stddev, z_score, False, False)


def is_hotspot(
    event_count: int,
    max_magnitude: float | None,
    *,
    min_events: int,
    min_magnitude: float,
) -> bool:
    """Deterministic hotspot rule: density threshold plus optional magnitude floor."""
    if event_count < min_events:
        return False
    if min_magnitude > 0 and (
        max_magnitude is None or max_magnitude < min_magnitude
    ):
        return False
    return True


def _window_token(window_start: datetime | str) -> str:
    if isinstance(window_start, datetime):
        moment = window_start
        if moment.tzinfo is None:
            moment = moment.replace(tzinfo=timezone.utc)
        return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    return str(window_start)


def regional_alert_id(
    alert_type: str,
    grid_cell: str,
    window_start: datetime | str,
) -> str:
    """Stable alert ID for a (type, cell, window) triple.

    Replaying the same window produces the same ID, so the PostgreSQL upsert and
    Kafka key stay stable across restarts.
    """
    token = f"{alert_type}:{grid_cell}:{_window_token(window_start)}"
    return hashlib.sha256(token.encode("utf-8")).hexdigest()[:32]


def describe_anomaly(
    *,
    grid_cell: str,
    window_end: datetime,
    event_count: int,
    baseline: Baseline,
    threshold: float,
) -> str:
    mean = "N/A" if baseline.mean is None else f"{baseline.mean:.2f}"
    stddev = "N/A" if baseline.stddev is None else f"{baseline.stddev:.2f}"
    score = "N/A" if baseline.z_score is None else f"{baseline.z_score:.2f}"
    return (
        f"Regional activity spike in cell {grid_cell}: {event_count} events in the "
        f"window ending {window_end.strftime('%Y-%m-%d %H:%M')} UTC. "
        f"Baseline mean={mean}, sample stddev={stddev}, samples={baseline.samples}, "
        f"z={score} (threshold >= {threshold:.1f}). "
        "Analytical rule from QuakeWatch's own history; not an official hazard "
        "classification and not a prediction."
    )


def describe_hotspot(
    *,
    grid_cell: str,
    window_end: datetime,
    event_count: int,
    max_magnitude: float | None,
    min_events: int,
    min_magnitude: float,
) -> str:
    magnitude = "N/A" if max_magnitude is None else f"{max_magnitude:.1f}"
    return (
        f"Seismic hotspot in cell {grid_cell}: {event_count} events in the window "
        f"ending {window_end.strftime('%Y-%m-%d %H:%M')} UTC, at or above the "
        f"configured density threshold of {min_events} events "
        f"(magnitude floor {min_magnitude:.1f}, observed max M{magnitude}). "
        "Analytical rule, not an official hazard classification."
    )
