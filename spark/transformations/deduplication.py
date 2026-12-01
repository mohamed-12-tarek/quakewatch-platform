"""Watermark-based deduplication by event_id."""

from __future__ import annotations

from pyspark.sql import DataFrame


def deduplicate_events(df: DataFrame, watermark: str) -> DataFrame:
    """Deduplicate by ``event_id`` and let the event-time watermark expire state.

    ``dropDuplicates(["event_id"])`` after ``withWatermark`` does NOT evict state,
    because the watermark column is not part of the dedup key (verified on
    Spark 4.3.0: state rows grew without bound while the watermark advanced).
    ``dropDuplicatesWithinWatermark`` keys on ``event_id`` only and expires each
    key once the watermark passes it, so state stays bounded.

    A re-sent copy of an event whose state has already expired is older than the
    watermark and is dropped as late data, so it is never emitted twice. This is
    what happens with the USGS ``all_hour`` feed, which repeats every event for
    about an hour.
    """
    return df.withWatermark("event_ts", watermark).dropDuplicatesWithinWatermark(["event_id"])
