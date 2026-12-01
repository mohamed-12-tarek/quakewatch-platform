-- QuakeWatch serving schema (PostgreSQL 17)
-- Ordered init script executed once by the postgres image on first start.
-- All timestamps are TIMESTAMPTZ (UTC).

CREATE TABLE IF NOT EXISTS earthquake_events (
    event_id       VARCHAR(100) PRIMARY KEY,
    magnitude      DOUBLE PRECISION NOT NULL,
    place          TEXT,
    longitude      DOUBLE PRECISION NOT NULL,
    latitude       DOUBLE PRECISION NOT NULL,
    depth_km       DOUBLE PRECISION,
    event_time     TIMESTAMPTZ NOT NULL,
    event_type     VARCHAR(50),
    status         VARCHAR(50),
    source         VARCHAR(30) NOT NULL,
    ingest_time    TIMESTAMPTZ NOT NULL,
    processed_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_event_latitude CHECK (latitude BETWEEN -90 AND 90),
    CONSTRAINT chk_event_longitude CHECK (longitude BETWEEN -180 AND 180),
    CONSTRAINT chk_event_depth CHECK (depth_km IS NULL OR depth_km >= 0),
    CONSTRAINT chk_event_magnitude CHECK (magnitude = magnitude) -- rejects NaN
);

CREATE INDEX IF NOT EXISTS idx_earthquake_events_time
    ON earthquake_events (event_time DESC);

CREATE INDEX IF NOT EXISTS idx_earthquake_events_magnitude
    ON earthquake_events (magnitude DESC);

CREATE INDEX IF NOT EXISTS idx_earthquake_events_place
    ON earthquake_events (place);

CREATE INDEX IF NOT EXISTS idx_earthquake_events_ingest
    ON earthquake_events (ingest_time DESC);

CREATE TABLE IF NOT EXISTS earthquake_aggregates (
    window_start     TIMESTAMPTZ NOT NULL,
    window_end       TIMESTAMPTZ NOT NULL,
    grid_cell        VARCHAR(100) NOT NULL,
    event_count      INTEGER NOT NULL,
    avg_magnitude    DOUBLE PRECISION,
    max_magnitude    DOUBLE PRECISION,
    avg_depth        DOUBLE PRECISION,
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (window_start, window_end, grid_cell),
    CONSTRAINT chk_aggregate_count CHECK (event_count >= 0)
);

CREATE INDEX IF NOT EXISTS idx_aggregates_window_end
    ON earthquake_aggregates (window_end DESC);

CREATE TABLE IF NOT EXISTS earthquake_alerts (
    alert_id       VARCHAR(150) PRIMARY KEY,
    event_id       VARCHAR(100),
    grid_cell      VARCHAR(100),
    alert_type     VARCHAR(50) NOT NULL,
    severity       VARCHAR(30),
    description    TEXT NOT NULL,
    magnitude      DOUBLE PRECISION,
    anomaly_score  DOUBLE PRECISION,
    detected_at    TIMESTAMPTZ NOT NULL,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_alerts_detected_at
    ON earthquake_alerts (detected_at DESC);

CREATE INDEX IF NOT EXISTS idx_alerts_type
    ON earthquake_alerts (alert_type);

CREATE INDEX IF NOT EXISTS idx_alerts_event_id
    ON earthquake_alerts (event_id);

-- No foreign key from alerts to events: streaming sinks may write an alert
-- before/independently of the event row. Documented in design decisions.

CREATE TABLE IF NOT EXISTS regional_statistics (
    window_start       TIMESTAMPTZ NOT NULL,
    grid_cell          VARCHAR(100) NOT NULL,
    event_count        INTEGER NOT NULL,
    avg_magnitude      DOUBLE PRECISION,
    max_magnitude      DOUBLE PRECISION,
    anomaly_score      DOUBLE PRECISION,
    baseline_samples   INTEGER,
    is_hotspot         BOOLEAN NOT NULL DEFAULT FALSE,
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (window_start, grid_cell),
    CONSTRAINT chk_regional_count CHECK (event_count >= 0),
    CONSTRAINT chk_regional_samples CHECK (baseline_samples IS NULL OR baseline_samples >= 0)
);

CREATE INDEX IF NOT EXISTS idx_regional_window
    ON regional_statistics (window_start DESC);

CREATE INDEX IF NOT EXISTS idx_regional_hotspot
    ON regional_statistics (is_hotspot)
    WHERE is_hotspot = TRUE;

CREATE TABLE IF NOT EXISTS daily_gold (
    event_date       DATE NOT NULL,
    grid_cell        VARCHAR(100) NOT NULL,
    total_events     BIGINT NOT NULL,
    avg_magnitude    DOUBLE PRECISION,
    max_magnitude    DOUBLE PRECISION,
    min_magnitude    DOUBLE PRECISION,
    total_alerts     BIGINT NOT NULL DEFAULT 0,
    generated_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (event_date, grid_cell),
    CONSTRAINT chk_gold_total CHECK (total_events >= 0),
    CONSTRAINT chk_gold_alerts CHECK (total_alerts >= 0)
);

CREATE INDEX IF NOT EXISTS idx_daily_gold_date
    ON daily_gold (event_date DESC);

CREATE TABLE IF NOT EXISTS pipeline_metrics (
    metric_id       BIGSERIAL PRIMARY KEY,
    component       VARCHAR(50) NOT NULL,
    metric_name     VARCHAR(100) NOT NULL,
    metric_value    DOUBLE PRECISION,
    recorded_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    details         JSONB
);

CREATE INDEX IF NOT EXISTS idx_pipeline_metrics_recorded
    ON pipeline_metrics (recorded_at DESC);

CREATE INDEX IF NOT EXISTS idx_pipeline_metrics_component
    ON pipeline_metrics (component, metric_name, recorded_at DESC);

-- Persisted DLQ records for the Data Quality dashboard page. The Kafka DLQ
-- remains the durable transport; this table is an analytical mirror with a
-- deterministic id so reprocessing does not duplicate rows.
CREATE TABLE IF NOT EXISTS dlq_events (
    dlq_id         VARCHAR(64) PRIMARY KEY,
    event_id       VARCHAR(100),
    error_reason   TEXT NOT NULL,
    source         VARCHAR(30),
    ingest_time    TIMESTAMPTZ,
    payload        TEXT,
    recorded_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_dlq_events_reason
    ON dlq_events (error_reason);

CREATE INDEX IF NOT EXISTS idx_dlq_events_recorded
    ON dlq_events (recorded_at DESC);

