"""USGS GeoJSON client with bounded retries, timeouts, and explicit failures."""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from typing import Any

import requests

logger = logging.getLogger(__name__)


class UsgsFetchError(RuntimeError):
    """Raised when the USGS feed cannot be fetched or is not a FeatureCollection."""


class UsgsClient:
    def __init__(
        self,
        url: str,
        *,
        timeout_seconds: float,
        max_retries: int,
        backoff_seconds: float,
        session: requests.Session | None = None,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self.url = url
        self.timeout_seconds = timeout_seconds
        self.max_retries = max_retries
        self.backoff_seconds = backoff_seconds
        self.session = session or requests.Session()
        self._sleep = sleep
        self.session.headers.setdefault(
            "User-Agent", "QuakeWatch/0.1 (DEPI educational project; contact: local)"
        )

    def fetch(self) -> dict[str, Any]:
        """Fetch the feed; raise UsgsFetchError after all bounded retries fail."""
        last_error: Exception | None = None
        for attempt in range(self.max_retries + 1):
            try:
                response = self.session.get(self.url, timeout=self.timeout_seconds)
                if response.status_code != 200:
                    raise UsgsFetchError(
                        f"USGS returned HTTP {response.status_code} for {self.url}"
                    )
                try:
                    payload = response.json()
                except ValueError as exc:
                    raise UsgsFetchError(f"USGS response is not valid JSON: {exc}") from exc

                if not isinstance(payload, dict) or payload.get("type") != "FeatureCollection":
                    raise UsgsFetchError("USGS response is not a GeoJSON FeatureCollection")
                features = payload.get("features")
                if not isinstance(features, list):
                    raise UsgsFetchError("USGS FeatureCollection has no features array")
                return payload
            except (requests.RequestException, UsgsFetchError) as exc:
                last_error = exc
                if attempt >= self.max_retries:
                    break
                delay = self.backoff_seconds * (2**attempt)
                retry_after = getattr(getattr(exc, "response", None), "headers", {}) or {}
                header_delay = retry_after.get("Retry-After")
                if header_delay and str(header_delay).isdigit():
                    delay = max(delay, float(header_delay))
                logger.warning(
                    "USGS fetch attempt %d/%d failed: %s; retrying in %.1fs",
                    attempt + 1,
                    self.max_retries + 1,
                    exc,
                    delay,
                )
                if delay > 0:
                    self._sleep(delay)

        raise UsgsFetchError(
            f"USGS feed unavailable after {self.max_retries + 1} attempts: {last_error}"
        ) from last_error
