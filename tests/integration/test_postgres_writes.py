"""Sink behaviour against a real PostgreSQL: idempotent upserts and restart safety.

Replaying the same micro-batch (what a Spark restart or replay does) must never
create duplicate rows or overwrite newer data with older data.
"""

from __future__ import annotations

from datetime import datetime, timedelta

import pytest

from spark.schemas.alert_schema import ALERT_SCHEMA
from spark.utils import postgres_utils as pu
from spark.utils import regional_stats as rs

pytestmark = pytest.mark.integration


def t(minutes: int = 0) -> datetime:
    """Naive UTC datetime, the way Spark rows deliver timestamps."""
    return datetime(2026, 11, 29, 10, 0) + timedelta(minutes=minutes)


EVENT_COLS = (
    "event_id string, magnitude double, place string, longitude double, latitude double, "
    "depth_km double, event_ts timestamp, event_type string, status string, source string, "
    "ingest_ts timestamp"
)


def events_df(spark, rows):
    return spark.createDataFrame(rows, EVENT_COLS)


def ev(event_id="e1", mag=3.0, minutes=0):
    return (event_id, mag, "place", 10.0, 20.0, 5.0, t(minutes), "earthquake", "reviewed", "USGS", t(1))


# ---------------------------------------------------------------- events
def test_event_upsert_is_idempotent_and_stores_utc(spark, pg):
    df = events_df(spark, [ev("a"), ev("b", mag=4.0)])
    for _ in range(3):  # replay the same batch three times
        pu.upsert_events(df, 0)
    assert pg("SELECT COUNT(*), COUNT(DISTINCT event_id) FROM earthquake_events") == [(2, 2)]
    (stored,) = pg("SELECT event_time AT TIME ZONE 'UTC' FROM earthquake_events WHERE event_id='a'")
    assert stored[0] == t()


def test_older_observation_never_overwrites_a_newer_one(spark, pg):
    pu.upsert_events(events_df(spark, [ev("a", mag=3.0, minutes=10)]), 0)
    pu.upsert_events(events_df(spark, [ev("a", mag=9.9, minutes=5)]), 1)  # older
    assert pg("SELECT magnitude FROM earthquake_events") == [(3.0,)]
    pu.upsert_events(events_df(spark, [ev("a", mag=3.5, minutes=10)]), 2)  # same time: update
    assert pg("SELECT magnitude FROM earthquake_events") == [(3.5,)]


# ------------------------------------------------------------- aggregates
def test_aggregate_upsert_replaces_by_window_key(spark, pg):
    cols = (
        "window_start timestamp, window_end timestamp, grid_cell string, event_count int, "
        "avg_magnitude double, max_magnitude double, avg_depth double"
    )
    first = spark.createDataFrame([(t(), t(5), "1.0_1.0", 2, 3.0, 4.0, 5.0)], cols)
    later = spark.createDataFrame([(t(), t(5), "1.0_1.0", 3, 3.2, 4.0, 5.0)], cols)
    pu.upsert_aggregates(first, 0)
    pu.upsert_aggregates(later, 1)  # Update-mode output re-emits the growing window
    pu.upsert_aggregates(later, 1)
    assert pg("SELECT COUNT(*), MAX(event_count) FROM earthquake_aggregates") == [(1, 3)]


# ----------------------------------------------------------------- alerts
def alert(alert_id="x1", description="d1"):
    return {
        "alert_id": alert_id, "event_id": "e1", "grid_cell": "1.0_1.0",
        "alert_type": "STRONG_EARTHQUAKE", "severity": "WARNING", "description": description,
        "magnitude": 4.6, "anomaly_score": None, "detected_at": t(),
    }  # fmt: skip


def test_alert_upsert_keeps_original_created_at(spark, pg):
    pu.upsert_alerts(spark.createDataFrame([alert()], ALERT_SCHEMA), 0)
    (created,) = pg("SELECT created_at FROM earthquake_alerts")[0]
    pu.upsert_alerts(spark.createDataFrame([alert(description="d2")], ALERT_SCHEMA), 1)
    assert pg("SELECT COUNT(*), MAX(description) FROM earthquake_alerts") == [(1, "d2")]
    assert pg("SELECT created_at FROM earthquake_alerts")[0][0] == created


# -------------------------------------------------------------------- DLQ
def test_dlq_is_mirrored_once_and_the_handler_accepts_batch_id(spark, pg):
    cols = "dlq_id string, event_id string, error_reason string, source string, ingest_ts timestamp, payload string"
    row = ("d" * 32, None, "invalid_json", "USGS", t(), "{bad")
    df = spark.createDataFrame([row], cols)
    pu.upsert_dlq(df, 0)
    pu.upsert_dlq(df, 0)
    assert pg("SELECT COUNT(*), MAX(error_reason), MAX(payload) FROM dlq_events") == [
        (1, "invalid_json", "{bad")
    ]
    # Exactly how foreachBatch invokes it; an empty batch must return before Kafka.
    pu.publish_dlq_to_kafka(df.limit(0), 7, bootstrap_servers="unused:9092", topic="quake.dlq")


# ------------------------------------------------------- regional / anomaly
WINDOW_COLS = (
    "window_start timestamp, window_end timestamp, grid_cell string, event_count int, "
    "avg_magnitude double, max_magnitude double, avg_depth double"
)


def windows(spark, counts, cell="1.0_1.0", start_minute=0, max_mag=3.0):
    rows = [
        (t(start_minute + 5 * i), t(start_minute + 5 * i + 5), cell, c, 2.0, max_mag, 5.0)
        for i, c in enumerate(counts)
    ]
    return spark.createDataFrame(rows, WINDOW_COLS)


@pytest.fixture
def regional(monkeypatch):
    published = []
    monkeypatch.setattr(
        rs, "publish_alerts_to_kafka", lambda df, servers, topic: published.append(df.count())
    )

    def run(df):
        rs.write_regional_statistics(
            df, 0, min_baseline_samples=5, baseline_windows=288, z_threshold=3.0,
            hotspot_min_events=8, hotspot_min_magnitude=0.0,
            bootstrap_servers="unused:9092", alerts_topic="quake.alerts",
        )  # fmt: skip

    run.published = published
    return run


def test_warm_up_cells_get_no_score_and_no_spike_alert(spark, pg, regional):
    regional(windows(spark, [2, 3, 2]))  # only 0,1,2 prior samples
    rows = pg("SELECT anomaly_score, baseline_samples FROM regional_statistics ORDER BY window_start")
    assert rows == [(None, 0), (None, 1), (None, 2)]
    assert pg("SELECT COUNT(*) FROM earthquake_alerts WHERE alert_type='REGIONAL_ACTIVITY_SPIKE'") == [(0,)]


def test_spike_after_baseline_raises_one_alert_and_replay_adds_nothing(spark, pg, regional):
    batch = windows(spark, [2, 3, 2, 3, 2, 3, 2, 30])  # 7 samples, then a clear spike
    regional(batch)
    (score, samples, hotspot) = pg(
        "SELECT anomaly_score, baseline_samples, is_hotspot FROM regional_statistics "
        "ORDER BY window_start DESC LIMIT 1"
    )[0]
    assert samples == 7 and score > 3.0 and hotspot is True
    types = dict(pg("SELECT alert_type, COUNT(*) FROM earthquake_alerts GROUP BY 1"))
    assert types == {"REGIONAL_ACTIVITY_SPIKE": 1, "SEISMIC_HOTSPOT": 1}

    before = (
        pg("SELECT COUNT(*) FROM regional_statistics")[0][0],
        pg("SELECT COUNT(*) FROM earthquake_alerts")[0][0],
    )
    regional(batch)  # restart / replay of the same windows
    after = (
        pg("SELECT COUNT(*) FROM regional_statistics")[0][0],
        pg("SELECT COUNT(*) FROM earthquake_alerts")[0][0],
    )
    assert before == after == (8, 2)


def test_zero_variance_history_gives_no_score(spark, pg, regional):
    regional(windows(spark, [2, 2, 2, 2, 2, 2, 12]))
    last = pg("SELECT anomaly_score, is_hotspot FROM regional_statistics ORDER BY window_start DESC LIMIT 1")[0]
    assert last == (None, True)  # no z-score, but the absolute hotspot rule still fires
