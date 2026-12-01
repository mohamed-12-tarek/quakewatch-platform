import json
import math
from pathlib import Path

from ingestion.validator import parse_iso8601_utc, validate_event

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"


def canonical() -> dict:
    return {
        "event_id": "us7000test01",
        "magnitude": 4.8,
        "place": "Test region",
        "longitude": 32.55,
        "latitude": 29.9,
        "depth_km": 12.5,
        "event_time": "2026-11-27T00:45:00.000Z",
        "event_type": "earthquake",
        "status": "reviewed",
        "source": "USGS",
        "ingest_time": "2026-11-27T00:46:00.000Z",
    }


def test_valid_event_has_no_errors() -> None:
    assert validate_event(canonical()) == []


def test_non_object_is_rejected() -> None:
    assert validate_event(["not", "an", "event"]) == ["event must be a JSON object"]


def test_missing_required_fields_are_reported() -> None:
    event = canonical()
    event.pop("event_id")
    event.pop("source")
    errors = validate_event(event)
    assert any("event_id" in error for error in errors)
    assert any("source" in error for error in errors)


def test_blank_event_id_is_rejected() -> None:
    event = canonical()
    event["event_id"] = "   "
    assert any("event_id" in error for error in validate_event(event))


def test_nan_and_infinity_are_rejected() -> None:
    for bad in (math.nan, math.inf, -math.inf):
        event = canonical()
        event["magnitude"] = bad
        assert any("magnitude" in error for error in validate_event(event))


def test_boolean_is_not_numeric() -> None:
    event = canonical()
    event["magnitude"] = True
    assert any("magnitude" in error for error in validate_event(event))


def test_coordinate_bounds() -> None:
    event = canonical()
    event["latitude"] = 90.0001
    assert any("latitude" in error for error in validate_event(event))
    event = canonical()
    event["longitude"] = -180.0001
    assert any("longitude" in error for error in validate_event(event))


def test_naive_timestamp_is_rejected() -> None:
    event = canonical()
    event["event_time"] = "2026-11-27T00:45:00"
    assert any("event_time" in error for error in validate_event(event))


def test_non_utc_timestamp_is_rejected() -> None:
    event = canonical()
    event["event_time"] = "2026-11-27T00:45:00+02:00"
    assert any("event_time" in error for error in validate_event(event))


def test_parse_iso8601_accepts_z_suffix() -> None:
    parsed = parse_iso8601_utc("2026-11-27T00:45:00Z")
    assert parsed.tzinfo is not None
    assert parsed.utcoffset().total_seconds() == 0


def test_optional_fields_do_not_cause_failure() -> None:
    event = canonical()
    event["place"] = None
    event["status"] = None
    event["depth_km"] = None
    event["event_type"] = None
    assert validate_event(event) == []


def test_fixture_collection_is_labelled_test_data() -> None:
    payload = json.loads((FIXTURES / "usgs_featurecollection_sample.json").read_text())
    assert "TEST FIXTURE" in payload["metadata"]["title"]
