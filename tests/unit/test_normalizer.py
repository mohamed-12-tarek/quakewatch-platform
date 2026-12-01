import json
from datetime import UTC, datetime
from pathlib import Path

import pytest

from ingestion.event_normalizer import (
    NormalizationError,
    epoch_ms_to_iso_utc,
    feature_signature,
    normalize_feature,
)

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"


def load(name: str) -> dict:
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))


def test_coordinates_keep_geojson_order() -> None:
    event = normalize_feature(load("usgs_feature_valid.json"))
    assert event["longitude"] == 32.55
    assert event["latitude"] == 29.9
    assert event["depth_km"] == 12.5
    assert event["source"] == "USGS"


def test_epoch_milliseconds_convert_to_utc_iso() -> None:
    expected = datetime.fromtimestamp(1795740300000 / 1000, tz=UTC)
    value = epoch_ms_to_iso_utc(1795740300000)
    assert value == expected.isoformat(timespec="milliseconds").replace("+00:00", "Z")
    assert value == "2026-11-27T00:45:00.000Z"


def test_optional_fields_may_be_absent() -> None:
    feature = load("usgs_feature_valid.json")
    feature["properties"].pop("place")
    feature["properties"].pop("status")
    feature["geometry"]["coordinates"] = feature["geometry"]["coordinates"][:2]
    event = normalize_feature(feature)
    assert event["place"] is None
    assert event["status"] is None
    assert event["depth_km"] is None


def test_missing_magnitude_is_rejected() -> None:
    with pytest.raises(NormalizationError, match="magnitude"):
        normalize_feature(load("usgs_feature_missing_mag.json"))


def test_longitude_out_of_range_is_rejected() -> None:
    with pytest.raises(NormalizationError, match="longitude"):
        normalize_feature(load("usgs_feature_bad_coords.json"))


def test_latitude_out_of_range_is_rejected() -> None:
    feature = load("usgs_feature_valid.json")
    feature["geometry"]["coordinates"] = [32.55, 129.9, 10.0]
    with pytest.raises(NormalizationError, match="latitude"):
        normalize_feature(feature)


def test_negative_depth_is_rejected() -> None:
    feature = load("usgs_feature_valid.json")
    feature["geometry"]["coordinates"] = [32.55, 29.9, -1.0]
    with pytest.raises(NormalizationError, match="depth_km"):
        normalize_feature(feature)


def test_invalid_event_time_is_rejected() -> None:
    feature = load("usgs_feature_valid.json")
    feature["properties"]["time"] = "not-a-timestamp"
    with pytest.raises(NormalizationError, match="epoch milliseconds"):
        normalize_feature(feature)


def test_non_finite_magnitude_is_rejected() -> None:
    feature = load("usgs_feature_valid.json")
    feature["properties"]["mag"] = float("nan")
    with pytest.raises(NormalizationError, match="magnitude"):
        normalize_feature(feature)


def test_signature_changes_when_source_revision_changes() -> None:
    feature = load("usgs_feature_valid.json")
    first = feature_signature(feature)
    feature["properties"]["updated"] += 60000
    second = feature_signature(feature)
    assert first != second
    assert second is not None and second.startswith("us7000test01|")
