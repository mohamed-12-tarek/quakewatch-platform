"""GeoJSON -> canonical QuakeWatch event normalization.

GeoJSON coordinate order is [longitude, latitude, depth_km]; it is never
reversed. Source epoch milliseconds are converted to ISO-8601 UTC exactly once.
"""

from __future__ import annotations

import math
from datetime import UTC, datetime
from typing import Any

from .validator import parse_iso8601_utc, validate_event


class NormalizationError(ValueError):
    """Raised when a source feature cannot be normalized to the contract."""


def utc_now_iso() -> str:
    return datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def epoch_ms_to_iso_utc(value: Any) -> str:
    """Convert epoch milliseconds to an ISO-8601 UTC string (ms precision)."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise NormalizationError("event time must be numeric epoch milliseconds")
    if not math.isfinite(float(value)):
        raise NormalizationError("event time must be finite")
    try:
        moment = datetime.fromtimestamp(float(value) / 1000.0, tz=UTC)
    except (OverflowError, OSError, ValueError) as exc:
        raise NormalizationError(f"event time is out of range: {exc}") from exc
    return moment.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _optional_string(value: Any, field: str) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise NormalizationError(f"{field} must be a string when present")
    return value


def _number(value: Any, field: str) -> float | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise NormalizationError(f"{field} must be numeric")
    number = float(value)
    if not math.isfinite(number):
        raise NormalizationError(f"{field} must be finite")
    return number


def normalize_feature(
    feature: Any,
    *,
    ingest_time: str | None = None,
    source: str = "USGS",
) -> dict[str, Any]:
    """Normalize one USGS GeoJSON Feature into the canonical event contract."""
    if not isinstance(feature, dict):
        raise NormalizationError("feature must be a JSON object")

    event_id = feature.get("id")
    if not isinstance(event_id, str) or not event_id.strip():
        raise NormalizationError("feature id must be a non-blank string")

    properties = feature.get("properties")
    if not isinstance(properties, dict):
        raise NormalizationError("feature properties must be an object")

    geometry = feature.get("geometry")
    if not isinstance(geometry, dict):
        raise NormalizationError("feature geometry must be an object")

    coordinates = geometry.get("coordinates")
    if not isinstance(coordinates, (list, tuple)) or len(coordinates) < 2:
        raise NormalizationError(
            "geometry.coordinates must be [longitude, latitude, depth_km?]"
        )

    longitude = _number(coordinates[0], "longitude")
    latitude = _number(coordinates[1], "latitude")
    depth = _number(coordinates[2], "depth_km") if len(coordinates) > 2 else None

    event = {
        "event_id": event_id.strip(),
        "magnitude": _number(properties.get("mag"), "magnitude"),
        "place": _optional_string(properties.get("place"), "place"),
        "longitude": longitude,
        "latitude": latitude,
        "depth_km": depth,
        "event_time": epoch_ms_to_iso_utc(properties.get("time")),
        "event_type": _optional_string(properties.get("type"), "event_type"),
        "status": _optional_string(properties.get("status"), "status"),
        "source": source,
        "ingest_time": ingest_time or utc_now_iso(),
    }

    errors = validate_event(event)
    if errors:
        raise NormalizationError("; ".join(errors))

    # Defensive round-trip: guarantees the stored timestamp is parseable UTC.
    parse_iso8601_utc(event["event_time"])
    return event


def feature_signature(feature: Any) -> str | None:
    """Build a bounded dedup signature so the bridge does not re-send unchanged
    events on every poll. Downstream Spark dedup remains authoritative.

    USGS revisions change `properties.updated`, so revised events are re-sent.
    """
    if not isinstance(feature, dict):
        return None
    event_id = feature.get("id")
    if not isinstance(event_id, str) or not event_id:
        return None
    properties = feature.get("properties")
    if not isinstance(properties, dict):
        return f"{event_id}|"
    revision = properties.get("updated", properties.get("time"))
    magnitude = properties.get("mag")
    return f"{event_id}|{revision}|{magnitude}"
