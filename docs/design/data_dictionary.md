# Data Dictionary

All timestamps are UTC. Source epoch milliseconds are converted to ISO-8601
UTC exactly once, in the ingestion bridge.

## 1. Canonical event (Kafka `quake.raw` value, Bronze/Silver rows)

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `event_id` | string | yes | Stable USGS event identifier (`Feature.id`) |
| `magnitude` | double | yes for earthquakes | Reported magnitude (`properties.mag`) |
| `place` | string | no | Human-readable location (`properties.place`) |
| `longitude` | double | yes | Degrees, `[-180, 180]`, GeoJSON coordinate **index 0** |
| `latitude` | double | yes | Degrees, `[-90, 90]`, GeoJSON coordinate **index 1** |
| `depth_km` | double | no | Depth in km, GeoJSON coordinate **index 2**, ≥ 0 |
| `event_time` | string ISO-8601 UTC | yes | `properties.time` converted from epoch ms |
| `event_type` | string | no | `properties.type` |
| `status` | string | no | `properties.status` |
| `source` | string | yes | `USGS` |
| `ingest_time` | string ISO-8601 UTC | yes | Time the pipeline received the event |

Validation failures go to `quake.dlq` with this envelope:

| Field | Type | Description |
|-------|------|-------------|
| `payload` | object/string | Original or normalized payload |
| `error_reason` | string | Human-readable validation failure |
| `source` | string | `USGS` |
| `ingest_time` | string | UTC receipt time |
| `event_id` | string/null | Correlation identifier when available |

## 2. Kafka topics

| Topic | Key | Value |
|-------|-----|-------|
| `quake.raw` | `event_id` | canonical event JSON |
| `quake.dlq` | `event_id` or random | DLQ envelope JSON |
| `quake.alerts` | alert key (`alert_id`) | alert JSON |

## 3. PostgreSQL tables

### `earthquake_events`

Latest accepted normalized event per `event_id`. Primary key `event_id`.

Columns: `event_id`, `magnitude`, `place`, `longitude`, `latitude`, `depth_km`,
`event_time`, `event_type`, `status`, `source`, `ingest_time`, `processed_at`.
Checks enforce coordinate ranges and non-negative depth.

### `earthquake_aggregates`

5-minute event-time windows per grid cell. Primary key
`(window_start, window_end, grid_cell)`.

Columns: `event_count`, `avg_magnitude`, `max_magnitude`, `avg_depth`,
`updated_at`.

### `earthquake_alerts`

Deterministic `alert_id` primary key. Columns: `event_id`, `grid_cell`,
`alert_type`, `severity`, `description`, `magnitude`, `anomaly_score`,
`detected_at`, `created_at`.

### `regional_statistics`

Per-window regional intelligence. Primary key `(window_start, grid_cell)`.
Columns: `event_count`, `avg_magnitude`, `max_magnitude`, `anomaly_score`,
`baseline_samples`, `is_hotspot`, `updated_at`.

### `daily_gold`

Daily Gold analytics. Primary key `(event_date, grid_cell)`. Columns:
`total_events`, `avg_magnitude`, `max_magnitude`, `min_magnitude`,
`total_alerts`, `generated_at`.

### `pipeline_metrics`

Optional health snapshots. Columns: `component`, `metric_name`, `metric_value`,
`recorded_at`, `details` (JSONB). Only actually collected values are shown;
unavailable metrics display `N/A`.

## 4. Derived columns (Spark)

| Column | Definition |
|--------|------------|
| `event_ts` | `to_timestamp(event_time)` |
| `event_date` | `to_date(event_ts)` |
| `event_hour` | `date_trunc('hour', event_ts)` |
| `grid_cell` | `round(latitude, GRID_PRECISION) + "_" + round(longitude, GRID_PRECISION)` |
| `alert_id` | SHA-256 of `alert_type + ':' + event_id` (event alerts) |
| `alert_id` (window) | SHA-256 of `alert_type + ':' + grid_cell + ':' + window_start` |
