"""QuakeWatch ingestion bridge entry point.

Polls the USGS feed, normalizes each feature to the canonical contract, and
delivers one event per HTTP request to NiFi ListenHTTP. Invalid features are
delivered to NiFi's DLQ listener with a preserved payload and error reason.
"""

from __future__ import annotations

import argparse
import logging
import signal
import sys
import threading
import time
from collections import OrderedDict
from typing import Any

from .config import Settings
from .event_normalizer import (
    NormalizationError,
    feature_signature,
    normalize_feature,
    utc_now_iso,
)
from .nifi_client import NifiClient, NifiDeliveryError
from .usgs_client import UsgsClient, UsgsFetchError

logger = logging.getLogger("quakewatch.ingestion")


def configure_logging(level: str) -> None:
    logging.Formatter.converter = time.gmtime
    logging.basicConfig(
        level=getattr(logging, level, logging.INFO),
        format="%(asctime)sZ %(levelname)s %(name)s %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
        stream=sys.stdout,
        force=True,
    )


def build_dlq_envelope(feature: Any, reason: str) -> dict[str, Any]:
    event_id = None
    if isinstance(feature, dict) and isinstance(feature.get("id"), str):
        event_id = feature["id"]
    return {
        "payload": feature,
        "error_reason": reason,
        "source": "USGS",
        "ingest_time": utc_now_iso(),
        "event_id": event_id,
    }


class SeenCache:
    """Bounded insertion-ordered set used to avoid re-sending unchanged events."""

    def __init__(self, max_size: int) -> None:
        self.max_size = max_size
        self._items: OrderedDict[str, None] = OrderedDict()

    def __contains__(self, key: str) -> bool:
        return key in self._items

    def add(self, key: str) -> None:
        if key in self._items:
            self._items.move_to_end(key)
            return
        self._items[key] = None
        while len(self._items) > self.max_size:
            self._items.popitem(last=False)


def run_once(
    settings: Settings,
    usgs: UsgsClient,
    nifi: NifiClient,
    seen: SeenCache,
) -> dict[str, int]:
    stats = {
        "received": 0,
        "skipped": 0,
        "sent": 0,
        "invalid": 0,
        "errors": 0,
    }
    payload = usgs.fetch()
    features = payload.get("features", [])
    stats["received"] = len(features)
    logger.info("Fetched %d features from USGS", len(features))

    for feature in features:
        signature = feature_signature(feature)
        if signature is not None and signature in seen:
            stats["skipped"] += 1
            continue

        try:
            event = normalize_feature(feature)
        except NormalizationError as exc:
            envelope = build_dlq_envelope(feature, str(exc))
            try:
                nifi.post_dlq(envelope)
                stats["invalid"] += 1
                if signature is not None:
                    seen.add(signature)
                logger.warning(
                    "Invalid event sent to DLQ (event_id=%s): %s",
                    envelope.get("event_id"),
                    exc,
                )
            except NifiDeliveryError as delivery_exc:
                stats["errors"] += 1
                logger.error(
                    "Could not deliver invalid event to DLQ (event_id=%s): %s",
                    envelope.get("event_id"),
                    delivery_exc,
                )
            continue
        except Exception as exc:  # noqa: BLE001 - unexpected feature shape
            stats["errors"] += 1
            logger.exception("Unexpected normalization failure: %s", exc)
            envelope = build_dlq_envelope(feature, f"unexpected normalization error: {exc}")
            try:
                nifi.post_dlq(envelope)
                stats["invalid"] += 1
                if signature is not None:
                    seen.add(signature)
            except NifiDeliveryError as delivery_exc:
                logger.error("Could not deliver unexpected-error event to DLQ: %s", delivery_exc)
            continue

        try:
            nifi.post_event(event)
            stats["sent"] += 1
            if signature is not None:
                seen.add(signature)
        except NifiDeliveryError as exc:
            stats["errors"] += 1
            logger.error("Could not deliver event %s to NiFi: %s", event.get("event_id"), exc)

    return stats


def run(settings: Settings, *, once: bool = False) -> int:
    usgs = UsgsClient(
        settings.usgs_api_url,
        timeout_seconds=settings.request_timeout_seconds,
        max_retries=settings.max_retries,
        backoff_seconds=settings.retry_backoff_seconds,
    )
    nifi = NifiClient(
        settings.nifi_listen_url,
        settings.nifi_dlq_url,
        timeout_seconds=settings.nifi_request_timeout_seconds,
    )
    seen = SeenCache(settings.max_seen_signatures)
    stop_event = threading.Event()

    def _handle_signal(signum: int, _frame: Any) -> None:
        logger.info("Received signal %s; shutting down gracefully", signum)
        stop_event.set()

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    logger.info(
        "Ingestion bridge starting (interval=%ss, nifi=%s, dlq=%s)",
        settings.poll_interval_seconds,
        settings.nifi_listen_url,
        settings.nifi_dlq_url,
    )

    while not stop_event.is_set():
        cycle_start = time.monotonic()
        try:
            stats = run_once(settings, usgs, nifi, seen)
            logger.info(
                "Poll summary: received=%d sent=%d invalid=%d skipped=%d errors=%d",
                stats["received"],
                stats["sent"],
                stats["invalid"],
                stats["skipped"],
                stats["errors"],
            )
        except UsgsFetchError as exc:
            logger.error("USGS poll failed: %s", exc)
        except Exception:  # noqa: BLE001 - keep the poller alive
            logger.exception("Unexpected poll failure")

        if once:
            return 0

        elapsed = time.monotonic() - cycle_start
        remaining = max(0.0, settings.poll_interval_seconds - elapsed)
        if stop_event.wait(remaining):
            break

    logger.info("Ingestion bridge stopped")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="QuakeWatch USGS ingestion bridge")
    parser.add_argument(
        "--once",
        action="store_true",
        help="run a single poll and exit (used for verification/smoke tests)",
    )
    args = parser.parse_args(argv)

    settings = Settings.from_env()
    configure_logging(settings.log_level)
    return run(settings, once=args.once)


if __name__ == "__main__":
    raise SystemExit(main())
