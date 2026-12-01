"""Delivery of canonical events (and DLQ envelopes) to NiFi ListenHTTP."""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from typing import Any

import requests

logger = logging.getLogger(__name__)


class NifiDeliveryError(RuntimeError):
    """Raised when NiFi does not accept a FlowFile after bounded retries."""


class NifiClient:
    def __init__(
        self,
        listen_url: str,
        dlq_url: str,
        *,
        timeout_seconds: float,
        max_retries: int = 3,
        backoff_seconds: float = 1.0,
        session: requests.Session | None = None,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self.listen_url = listen_url
        self.dlq_url = dlq_url
        self.timeout_seconds = timeout_seconds
        self.max_retries = max_retries
        self.backoff_seconds = backoff_seconds
        self.session = session or requests.Session()
        self._sleep = sleep

    def _post(self, url: str, payload: dict[str, Any], headers: dict[str, str]) -> None:
        last_error: Exception | None = None
        for attempt in range(self.max_retries + 1):
            try:
                response = self.session.post(
                    url,
                    json=payload,
                    headers={"Content-Type": "application/json", **headers},
                    timeout=self.timeout_seconds,
                )
            except requests.RequestException as exc:
                last_error = exc
            else:
                if 200 <= response.status_code < 300:
                    return
                error = NifiDeliveryError(
                    f"NiFi rejected payload with HTTP {response.status_code}: "
                    f"{response.text[:300]}"
                )
                # Client errors (except 429) are not transient: fail fast.
                if response.status_code < 500 and response.status_code != 429:
                    raise error from None
                last_error = error

            if attempt >= self.max_retries:
                break
            delay = self.backoff_seconds * (2**attempt)
            logger.warning(
                "NiFi delivery attempt %d/%d to %s failed: %s; retrying in %.1fs",
                attempt + 1,
                self.max_retries + 1,
                url,
                last_error,
                delay,
            )
            if delay > 0:
                self._sleep(delay)

        raise NifiDeliveryError(
            f"NiFi delivery failed after {self.max_retries + 1} attempts: {last_error}"
        ) from last_error

    def post_event(self, event: dict[str, Any]) -> None:
        self._post(
            self.listen_url,
            event,
            {"X-QuakeWatch-Event-Id": str(event.get("event_id", ""))},
        )

    def post_dlq(self, envelope: dict[str, Any]) -> None:
        self._post(
            self.dlq_url,
            envelope,
            {"X-QuakeWatch-Status": "invalid"},
        )
