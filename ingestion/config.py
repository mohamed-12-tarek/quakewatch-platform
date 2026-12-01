"""Runtime configuration for the ingestion bridge (environment driven)."""

from __future__ import annotations

import os
from dataclasses import dataclass


def _int(name: str, default: int, minimum: int = 1) -> int:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    value = int(raw)
    if value < minimum:
        raise ValueError(f"{name} must be >= {minimum}, got {value}")
    return value


def _float(name: str, default: float, minimum: float = 0.0) -> float:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    value = float(raw)
    if value < minimum:
        raise ValueError(f"{name} must be >= {minimum}, got {value}")
    return value


@dataclass(frozen=True)
class Settings:
    usgs_api_url: str
    poll_interval_seconds: int
    request_timeout_seconds: float
    max_retries: int
    retry_backoff_seconds: float
    nifi_listen_url: str
    nifi_dlq_url: str
    nifi_request_timeout_seconds: float
    max_seen_signatures: int
    log_level: str

    @classmethod
    def from_env(cls) -> Settings:
        return cls(
            usgs_api_url=os.getenv(
                "USGS_API_URL",
                "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/all_hour.geojson",
            ),
            poll_interval_seconds=_int("POLL_INTERVAL_SECONDS", 60),
            request_timeout_seconds=_float("USGS_REQUEST_TIMEOUT_SECONDS", 20.0, 0.1),
            max_retries=_int("USGS_MAX_RETRIES", 3, 0),
            retry_backoff_seconds=_float("USGS_RETRY_BACKOFF_SECONDS", 2.0, 0.0),
            nifi_listen_url=os.getenv(
                "NIFI_LISTEN_URL", "http://nifi:8082/contentListener"
            ),
            nifi_dlq_url=os.getenv("NIFI_DLQ_URL", "http://nifi:8083/dlqListener"),
            nifi_request_timeout_seconds=_float("NIFI_REQUEST_TIMEOUT_SECONDS", 15.0, 0.1),
            max_seen_signatures=_int("MAX_SEEN_SIGNATURES", 100_000),
            log_level=os.getenv("LOG_LEVEL", "INFO").upper(),
        )
