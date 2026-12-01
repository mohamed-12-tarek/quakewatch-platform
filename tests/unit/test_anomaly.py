"""Deterministic regional anomaly, hotspot, and alert-ID tests.

These import only pure Python helpers (no Spark, no database), so they run on a
plain developer machine and in CI without a cluster.
"""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from spark.transformations.anomaly import (
    Baseline,
    compute_baseline,
    describe_anomaly,
    describe_hotspot,
    is_hotspot,
    regional_alert_id,
)


def test_no_history_is_warming_up_without_score():
    result = compute_baseline([], 12, min_samples=5)
    assert result == Baseline(0, None, None, None, True, False)


def test_insufficient_history_is_warming_up_without_score():
    result = compute_baseline([1, 2, 3], 12, min_samples=5)
    assert result.samples == 3
    assert result.warming_up is True
    assert result.z_score is None
    assert result.mean == pytest.approx(2.0)


def test_zero_variance_never_divides_by_zero():
    result = compute_baseline([2, 2, 2, 2, 2], 9, min_samples=5)
    assert result.zero_variance is True
    assert result.warming_up is False
    assert result.stddev == 0
    assert result.z_score is None


def test_z_score_uses_sample_stddev():
    history = [1, 2, 3, 4, 5]
    result = compute_baseline(history, 9, min_samples=5)
    mean = 3.0
    sample_stddev = (sum((value - mean) ** 2 for value in history) / 4) ** 0.5
    assert result.samples == 5
    assert result.mean == pytest.approx(mean)
    assert result.stddev == pytest.approx(sample_stddev)
    assert result.z_score == pytest.approx((9 - mean) / sample_stddev)


def test_max_samples_keeps_most_recent_observations():
    history = [100, 1, 2, 3, 4, 5]
    result = compute_baseline(history, 6, min_samples=3, max_samples=3)
    assert result.samples == 3
    assert result.mean == pytest.approx(4.0)


def test_nan_and_none_history_values_are_ignored():
    result = compute_baseline([None, 1, float("nan"), 2, 3, 4, 5], 9, min_samples=5)
    assert result.samples == 5
    assert result.mean == pytest.approx(3.0)


def test_hotspot_requires_density_threshold():
    assert is_hotspot(7, 5.0, min_events=8, min_magnitude=0.0) is False
    assert is_hotspot(8, 5.0, min_events=8, min_magnitude=0.0) is True


def test_hotspot_optional_magnitude_floor():
    assert is_hotspot(8, 2.0, min_events=8, min_magnitude=3.0) is False
    assert is_hotspot(8, 3.0, min_events=8, min_magnitude=3.0) is True
    assert is_hotspot(8, None, min_events=8, min_magnitude=3.0) is False


def test_alert_id_is_stable_and_window_sensitive():
    window = datetime(2026, 11, 27, 12, 5, tzinfo=UTC)
    first = regional_alert_id("SEISMIC_HOTSPOT", "10.1_20.2", window)
    second = regional_alert_id("SEISMIC_HOTSPOT", "10.1_20.2", window)
    other = regional_alert_id(
        "SEISMIC_HOTSPOT", "10.1_20.2", datetime(2026, 11, 27, 12, 10, tzinfo=UTC)
    )
    assert first == second
    assert first != other
    assert len(first) == 32
    assert int(first, 16) >= 0


def test_alert_id_normalizes_naive_datetime_to_utc():
    naive = datetime(2026, 11, 27, 12, 5)
    aware = datetime(2026, 11, 27, 12, 5, tzinfo=UTC)
    assert regional_alert_id("SEISMIC_HOTSPOT", "1.0_2.0", naive) == regional_alert_id(
        "SEISMIC_HOTSPOT", "1.0_2.0", aware
    )


def test_descriptions_expose_rule_and_baseline():
    window_end = datetime(2026, 11, 27, 12, 10, tzinfo=UTC)
    baseline = Baseline(5, 2.0, 0.5, 6.0, False, False)
    anomaly_text = describe_anomaly(
        grid_cell="10.1_20.2",
        window_end=window_end,
        event_count=5,
        baseline=baseline,
        threshold=3.0,
    )
    assert "samples=5" in anomaly_text
    assert "z=6.00" in anomaly_text
    assert "not an official hazard" in anomaly_text

    hotspot_text = describe_hotspot(
        grid_cell="10.1_20.2",
        window_end=window_end,
        event_count=8,
        max_magnitude=4.2,
        min_events=8,
        min_magnitude=0.0,
    )
    assert "8 events" in hotspot_text
    assert "threshold of 8" in hotspot_text
    assert "not an official hazard" in hotspot_text
