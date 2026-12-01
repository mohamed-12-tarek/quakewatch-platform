"""Validation rules for the canonical QuakeWatch event contract.

The rules mirror Section 3.4 of the blueprint. Optional fields (place, status,
depth_km, event_type) may be absent; required fields must be present and valid.
"""

from __future__ import annotations

import math
from datetime import UTC, datetime
from typing import Any

REQUIRED_FIELDS = ("event_id", "magnitude", "longitude", "latitude", "event_time", "source")


def parse_iso8601_utc(value: Any) -> datetime:
    """Parse an ISO-8601 timestamp and require an explicit UTC designator."""
    if not isinstance(value, str) or not value.strip():
        raise ValueError("event_time must be a non-empty ISO-8601 string")
    text = value.strip()
    if not (text.endswith("Z") or text.endswith("+00:00")):
        raise ValueError("event_time must be UTC (end with Z or +00:00)")
    parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("event_time must include a timezone")
    return parsed.astimezone(UTC)


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def validate_event(event: Any) -> list[str]:
    """Return a list of human-readable validation errors (empty when valid)."""
    errors: list[str] = []
    if not isinstance(event, dict):
        return ["event must be a JSON object"]

    for field in REQUIRED_FIELDS:
        if field not in event or event[field] is None:
            errors.append(f"missing required field: {field}")

    event_id = event.get("event_id")
    if event_id is not None and (not isinstance(event_id, str) or not event_id.strip()):
        errors.append("event_id must be a non-blank string")

    magnitude = event.get("magnitude")
    if magnitude is not None:
        if not _is_number(magnitude) or not math.isfinite(float(magnitude)):
            errors.append("magnitude must be a finite number")

    longitude = event.get("longitude")
    if longitude is not None:
        if not _is_number(longitude) or not math.isfinite(float(longitude)):
            errors.append("longitude must be a finite number")
        elif not (-180.0 <= float(longitude) <= 180.0):
            errors.append("longitude must be within [-180, 180]")

    latitude = event.get("latitude")
    if latitude is not None:
        if not _is_number(latitude) or not math.isfinite(float(latitude)):
            errors.append("latitude must be a finite number")
        elif not (-90.0 <= float(latitude) <= 90.0):
            errors.append("latitude must be within [-90, 90]")

    depth = event.get("depth_km")
    if depth is not None:
        if not _is_number(depth) or not math.isfinite(float(depth)):
            errors.append("depth_km must be a finite number")
        elif float(depth) < 0:
            errors.append("depth_km must be non-negative")

    event_time = event.get("event_time")
    if event_time is not None:
        try:
            parse_iso8601_utc(event_time)
        except (ValueError, TypeError) as exc:
            errors.append(f"event_time is not a valid ISO-8601 UTC timestamp: {exc}")

    source = event.get("source")
    if source is not None and (not isinstance(source, str) or not source.strip()):
        errors.append("source must be a non-blank string")

    for optional_text in ("place", "event_type", "status"):
        value = event.get(optional_text)
        if value is not None and not isinstance(value, str):
            errors.append(f"{optional_text} must be a string when present")

    return errors
