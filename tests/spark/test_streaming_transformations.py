"""Spark behaviour tests (local[2], no Kafka/PostgreSQL needed).

Fixtures are synthetic test data, NOT live USGS events.
"""

from __future__ import annotations

import json
import time
from datetime import datetime

import pytest

from spark.jobs.streaming_job import build_dlq_stream
from spark.schemas.earthquake_schema import EVENT_SCHEMA
from spark.transformations.aggregations import window_aggregates
from spark.transformations.cleaning import add_derived_columns, split_valid_invalid
from spark.transformations.deduplication import deduplicate_events
from spark.transformations.geospatial import grid_cell_column
from spark.transformations.intelligence import build_event_alerts
from spark.utils.kafka_utils import parse_kafka_stream

pytestmark = pytest.mark.spark


def event(event_id="t1", hhmm="10:00", **overrides):
    row = {
        "event_id": event_id,
        "magnitude": 3.0,
        "place": "synthetic",
        "longitude": 32.51,
        "latitude": 29.93,
        "depth_km": 10.0,
        "event_time": f"2026-11-29T{hhmm}:00.000Z",
        "event_type": "earthquake",
        "status": "reviewed",
        "source": "USGS",
        "ingest_time": "2026-11-29T00:00:00.000Z",
    }
    row.update(overrides)
    return row


def frame(spark, rows):
    return spark.createDataFrame(rows, schema=EVENT_SCHEMA)


# --------------------------------------------------------------------------
# cleaning / validation
# --------------------------------------------------------------------------
def test_valid_event_passes_and_gets_typed_derived_columns(spark):
    df = add_derived_columns(frame(spark, [event()]), grid_precision=1)
    valid, invalid = split_valid_invalid(df)
    assert invalid.count() == 0
    (row,) = valid.collect()
    assert row.event_ts == datetime(2026, 11, 29, 10, 0)
    assert str(row.event_date) == "2026-11-29"
    assert row.event_hour == datetime(2026, 11, 29, 10, 0)
    assert row.grid_cell == "29.9_32.5"


@pytest.mark.parametrize(
    ("overrides", "reason"),
    [
        ({"event_id": "  "}, "missing_or_blank_event_id"),
        ({"event_id": None}, "missing_or_blank_event_id"),
        ({"magnitude": None}, "missing_magnitude"),
        ({"magnitude": float("nan")}, "non_finite_magnitude"),
        ({"longitude": 181.0}, "longitude_out_of_range"),
        ({"latitude": -90.5}, "latitude_out_of_range"),
        ({"event_time": "not-a-time"}, "invalid_event_time"),
        ({"event_time": None}, "invalid_event_time"),
        ({"source": None}, "missing_source"),
        ({"depth_km": -1.0}, "negative_depth"),
    ],
)
def test_each_validation_rule_routes_to_invalid_with_a_reason(spark, overrides, reason):
    df = add_derived_columns(frame(spark, [event(**overrides)]), grid_precision=1)
    valid, invalid = split_valid_invalid(df)
    assert valid.count() == 0
    assert [r.error_reason for r in invalid.collect()] == [reason]


def test_optional_fields_may_be_absent(spark):
    df = add_derived_columns(
        frame(spark, [event(place=None, status=None, depth_km=None, event_type=None)]), 1
    )
    valid, invalid = split_valid_invalid(df)
    assert (valid.count(), invalid.count()) == (1, 0)


def test_grid_cell_is_deterministic_signed_and_single_sourced(spark):
    rows = [
        event("a", latitude=-33.87, longitude=-70.66),
        event("b", latitude=29.93, longitude=32.51),
        event("c", latitude=29.93, longitude=32.51),
    ]
    df = add_derived_columns(frame(spark, rows), grid_precision=1)
    cells = {r.event_id: r.grid_cell for r in df.collect()}
    assert cells == {"a": "-33.9_-70.7", "b": "29.9_32.5", "c": "29.9_32.5"}
    # cleaning and the shared helper must never diverge
    assert {r.grid_cell for r in df.select(grid_cell_column(1).alias("grid_cell")).collect()} == set(
        cells.values()
    )


def test_event_time_is_parsed_as_utc_regardless_of_session_zone(spark):
    df = add_derived_columns(frame(spark, [event(event_time="2026-11-29T23:30:00.000Z")]), 1)
    (row,) = df.collect()
    assert str(row.event_date) == "2026-11-29"
    assert row.event_ts == datetime(2026, 11, 29, 23, 30)


# --------------------------------------------------------------------------
# explicit-schema Kafka parsing
# --------------------------------------------------------------------------
def _kafka_frame(spark, payloads):
    rows = [
        (None, p.encode(), "quake.raw", 0, i, datetime(2026, 11, 29, 10, 0, i))
        for i, p in enumerate(payloads)
    ]
    return spark.createDataFrame(
        rows, "key binary, value binary, topic string, partition int, offset long, timestamp timestamp"
    )


def test_malformed_json_is_preserved_for_the_dlq_and_good_rows_keep_kafka_metadata(spark):
    good, malformed = parse_kafka_stream(
        _kafka_frame(spark, [json.dumps(event("ok")), "{not json"]), EVENT_SCHEMA
    )
    assert [r.event_id for r in good.collect()] == ["ok"]
    assert [r.raw_value for r in malformed.collect()] == ["{not json"]
    good_row = good.collect()[0]
    assert (good_row.kafka_topic, good_row.kafka_partition, good_row.kafka_offset) == (
        "quake.raw",
        0,
        0,
    )


def test_empty_kafka_value_is_never_silently_dropped(spark):
    """from_json('') yields an all-null struct, so it passes parsing and must then be
    rejected by validation (and reach the DLQ) instead of disappearing."""
    good, malformed = parse_kafka_stream(_kafka_frame(spark, [""]), EVENT_SCHEMA)
    valid, invalid = split_valid_invalid(add_derived_columns(good, 1))
    assert valid.count() == 0
    assert malformed.count() + invalid.count() == 1


def test_dlq_ids_are_deterministic_so_replays_do_not_duplicate_rows(spark):
    kafka = _kafka_frame(
        spark, ["{not json", json.dumps(event("bad", latitude=95.0)), json.dumps(event("ok"))]
    )

    def build():
        parsed, malformed = parse_kafka_stream(kafka, EVENT_SCHEMA)
        _, invalid = split_valid_invalid(add_derived_columns(parsed, 1))
        return build_dlq_stream(malformed, invalid)

    first = sorted((r.dlq_id, r.error_reason) for r in build().collect())
    time.sleep(1.1)  # wall-clock must not influence the id
    second = sorted((r.dlq_id, r.error_reason) for r in build().collect())

    assert first == second
    assert sorted(reason for _, reason in first) == ["invalid_json", "latitude_out_of_range"]
    assert len({dlq_id for dlq_id, _ in first}) == 2
    assert all(len(dlq_id) == 32 for dlq_id, _ in first)


# --------------------------------------------------------------------------
# aggregation
# --------------------------------------------------------------------------
def test_sliding_window_counts_each_event_in_every_overlapping_slide(spark):
    rows = [
        event("a", "10:02", magnitude=2.0, depth_km=10.0),
        event("b", "10:03", magnitude=4.0, depth_km=30.0),
        event("c", "10:03", magnitude=9.0, latitude=-10.0, longitude=-10.0),
    ]
    df = add_derived_columns(frame(spark, rows), 1)
    agg = window_aggregates(df, window_duration="5 minutes", window_slide="1 minute")
    result = agg.collect()

    # a (10:02) lies in slides starting 09:58-10:02, b (10:03) in 09:59-10:03:
    # six distinct windows for the shared cell, five for the lone event.
    assert len(result) == 11
    cell = [r for r in result if r.grid_cell == "29.9_32.5"]
    assert len(cell) == 6
    both = [r for r in cell if r.event_count == 2]  # windows containing both a and b
    assert len(both) == 4
    row = both[0]
    assert (row.avg_magnitude, row.max_magnitude, row.avg_depth) == (3.0, 4.0, 20.0)
    assert (row.window_end - row.window_start).total_seconds() == 300


# --------------------------------------------------------------------------
# alerts
# --------------------------------------------------------------------------
def test_alert_rules_thresholds_and_deterministic_ids(spark):
    rows = [
        event("m44", magnitude=4.4),
        event("m45", magnitude=4.5),
        event("m59", magnitude=5.9),
        event("m60", magnitude=6.0),
        event("m72", magnitude=7.2),
    ]
    df = add_derived_columns(frame(spark, rows), 1)

    def alerts():
        return build_event_alerts(df, strong_magnitude=4.5, major_magnitude=6.0)

    first = {r.event_id: r for r in alerts().collect()}
    again = {r.event_id: r.alert_id for r in alerts().collect()}

    assert set(first) == {"m45", "m59", "m60", "m72"}  # 4.4 is below the strong threshold
    assert {k: v.alert_type for k, v in first.items()} == {
        "m45": "STRONG_EARTHQUAKE",
        "m59": "STRONG_EARTHQUAKE",
        "m60": "MAJOR_EARTHQUAKE",
        "m72": "MAJOR_EARTHQUAKE",
    }
    assert {k: v.severity for k, v in first.items()}["m60"] == "CRITICAL"
    assert {k: v.alert_id for k, v in first.items()} == again  # stable on reprocessing
    assert len({v.alert_id for v in first.values()}) == 4
    assert "not an official hazard classification" in first["m45"].description


# --------------------------------------------------------------------------
# streaming deduplication (real Structured Streaming, file source -> memory sink)
# --------------------------------------------------------------------------
def _run_dedup_stream(spark, tmp_path, name, delay, batches):
    """Feed JSON files batch by batch and return (emitted ids, state rows per batch)."""
    inbox = tmp_path / f"in_{name}"
    inbox.mkdir()
    raw = spark.readStream.schema(EVENT_SCHEMA).json(str(inbox))
    valid, _ = split_valid_invalid(add_derived_columns(raw, 1))
    query = (
        deduplicate_events(valid, delay)
        .writeStream.format("memory")
        .queryName(name)
        .outputMode("append")
        .option("checkpointLocation", str(tmp_path / f"ck_{name}"))
        .start()
    )
    state_rows = []
    try:
        for index, rows in enumerate(batches):
            (inbox / f"b{index}.json").write_text("\n".join(json.dumps(r) for r in rows))
            query.processAllAvailable()
            time.sleep(0.5)
            progress = query.lastProgress
            operators = (progress or {}).get("stateOperators") or [{}]
            state_rows.append(operators[0].get("numRowsTotal"))
        emitted = [r.event_id for r in spark.table(name).collect()]
    finally:
        query.stop()
    return emitted, state_rows


def test_streaming_dedup_emits_each_event_once_and_bounds_state(spark, tmp_path):
    batches = [
        [event("A", "10:00"), event("B", "10:01"), event("A", "10:00")],  # in-batch duplicate
        [event("A", "10:00"), event("C", "13:00")],  # re-sent A; clock jumps ahead
        [event("D", "14:00")],
        [event("E", "15:00")],
        [event("F", "16:00")],
        [event("G", "17:00")],
    ]
    emitted, state_rows = _run_dedup_stream(spark, tmp_path, "dedup_bounded", "2 hours", batches)

    assert sorted(emitted) == ["A", "B", "C", "D", "E", "F", "G"]
    # The watermark must evict old keys: state may not grow with every event.
    assert max(state_rows) <= 4, f"dedup state grew without bound: {state_rows}"
    assert state_rows[-1] < len(emitted), state_rows


@pytest.mark.parametrize("delay", ["10 minutes", "2 hours"])
def test_event_resent_after_its_state_expired_is_not_counted_twice(spark, tmp_path, delay):
    """USGS repeats every event for about an hour. After the dedup key expires, a
    re-sent copy is older than the watermark and must be dropped as late data."""
    batches = [
        [event("A", "10:00")],
        [event("Z", "12:30")],
        [event("Y", "12:31")],
        [event("X", "12:32")],
        [event("A", "10:00")],  # re-sent long after expiry
        [event("A", "10:00")],
    ]
    name = f"dedup_resend_{delay.split()[0]}"
    emitted, _ = _run_dedup_stream(spark, tmp_path, name, delay, batches)
    assert emitted.count("A") == 1
    assert sorted(set(emitted)) == ["A", "X", "Y", "Z"]


def test_valid_json_of_the_wrong_shape_reaches_the_dlq_with_its_original_text(spark):
    """e.g. a raw USGS GeoJSON feature published to quake.raw: valid JSON, no flat fields."""
    geojson = json.dumps({"type": "Feature", "id": "ci1", "properties": {"mag": 2.1}, "geometry": None})
    parsed, malformed = parse_kafka_stream(_kafka_frame(spark, [geojson]), EVENT_SCHEMA)
    _, invalid = split_valid_invalid(add_derived_columns(parsed, 1))
    (row,) = build_dlq_stream(malformed, invalid).collect()
    assert row.error_reason == "missing_or_blank_event_id"
    assert row.payload == geojson
