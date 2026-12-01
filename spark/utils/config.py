"""Environment-driven configuration for Spark jobs."""

from __future__ import annotations

import os
from dataclasses import dataclass


def _int(name: str, default: int, minimum: int = 0) -> int:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    value = int(raw)
    if value < minimum:
        raise ValueError(f"{name} must be >= {minimum}, got {value}")
    return value


def _float(name: str, default: float) -> float:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    return float(raw)


def _required(name: str, default: str | None = None) -> str:
    value = os.getenv(name, default)
    if value is None or value.strip() == "":
        raise ValueError(f"{name} must be set")
    return value


@dataclass(frozen=True)
class Settings:
    kafka_bootstrap_servers: str
    raw_topic: str
    dlq_topic: str
    alerts_topic: str
    kafka_starting_offsets: str
    kafka_max_offsets_per_trigger: int
    trigger_interval: str
    postgres_host: str
    postgres_port: int
    postgres_db: str
    postgres_user: str
    postgres_password: str
    checkpoint_root: str
    data_lake_root: str
    grid_precision: int
    dedup_watermark: str
    window_duration: str
    window_slide: str
    strong_event_magnitude: float
    major_event_magnitude: float
    anomaly_z_threshold: float
    anomaly_min_baseline_samples: int
    anomaly_baseline_windows: int
    hotspot_min_events: int
    hotspot_min_magnitude: float
    regional_watermark: str
    regional_window_duration: str

    @classmethod
    def from_env(cls) -> Settings:
        return cls(
            kafka_bootstrap_servers=_required("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
            raw_topic=os.getenv("KAFKA_RAW_TOPIC", "quake.raw"),
            dlq_topic=os.getenv("KAFKA_DLQ_TOPIC", "quake.dlq"),
            alerts_topic=os.getenv("KAFKA_ALERTS_TOPIC", "quake.alerts"),
            kafka_starting_offsets=os.getenv("KAFKA_STARTING_OFFSETS", "latest"),
            kafka_max_offsets_per_trigger=_int("KAFKA_MAX_OFFSETS_PER_TRIGGER", 5000, 1),
            trigger_interval=os.getenv("SPARK_TRIGGER_INTERVAL", "30 seconds"),
            postgres_host=_required("POSTGRES_HOST", "postgres"),
            postgres_port=_int("POSTGRES_PORT", 5432, 1),
            postgres_db=_required("POSTGRES_DB", "quakewatch_db"),
            postgres_user=_required("POSTGRES_USER", "quakewatch"),
            postgres_password=_required("POSTGRES_PASSWORD"),
            checkpoint_root=os.getenv("SPARK_CHECKPOINT_ROOT", "/checkpoints"),
            data_lake_root=os.getenv("DATA_LAKE_ROOT", "/data_lake"),
            grid_precision=_int("GRID_PRECISION", 1, 0),
            dedup_watermark=os.getenv("DEDUP_WATERMARK", "2 hours"),
            window_duration=os.getenv("WINDOW_DURATION", "5 minutes"),
            window_slide=os.getenv("WINDOW_SLIDE", "1 minute"),
            strong_event_magnitude=_float("STRONG_EVENT_MAGNITUDE", 4.5),
            major_event_magnitude=_float("MAJOR_EVENT_MAGNITUDE", 6.0),
            anomaly_z_threshold=_float("ANOMALY_Z_THRESHOLD", 3.0),
            anomaly_min_baseline_samples=_int("ANOMALY_MIN_BASELINE_SAMPLES", 5, 2),
            anomaly_baseline_windows=_int("ANOMALY_BASELINE_WINDOWS", 288, 2),
            hotspot_min_events=_int("HOTSPOT_MIN_EVENTS", 8, 1),
            hotspot_min_magnitude=_float("HOTSPOT_MIN_MAGNITUDE", 0.0),
            regional_watermark=os.getenv("REGIONAL_WATERMARK", "10 minutes"),
            regional_window_duration=os.getenv("REGIONAL_WINDOW_DURATION", "5 minutes"),
        )
