# QuakeWatch

## Real-Time Global Earthquake Intelligence Platform

> **Project mission:** Build a reliable, observable, end-to-end
> real-time Data Engineering platform that ingests earthquake events
> from the USGS, validates and transports them through Apache NiFi and
> Kafka, processes them with Spark Structured Streaming, stores raw and
> refined data in a Parquet Data Lake, serves analytics through
> PostgreSQL, and presents live geospatial intelligence through
> Streamlit. Apache Airflow orchestrates the daily batch analytics
> enhancement.

**Project tagline:** Turning real-time seismic data into actionable
intelligence.

**Selected product direction** - Dashboard: Dark Intelligence UI -
Intelligence: Advanced --- geographic hotspot analytics and regional
activity anomaly detection - Scope: Full DEPI project requirements, plus
Airflow and carefully scoped enhancements - Deployment: Docker Compose,
local-first, no paid cloud dependency

------------------------------------------------------------------------

# 0. Instructions to the implementation agent

This document is the project source of truth. Read it completely before
changing code. Implement the project phase by phase, not as one large
unverified code dump.

## 0.1 Non-negotiable working rules

1.  **Inspect before modifying.** Inspect the repository, existing
    files, Docker environment, available memory, and current Git state
    before making changes. Preserve useful existing work.
2.  **Follow the assignment.** The uploaded DEPI brief is authoritative
    for required components and deliverables. If this blueprint adds a
    feature, label it as an enhancement; do not silently replace a
    required item.
3.  **No fabricated success.** Never claim a service, query, test,
    screenshot, or deployment works unless it was actually run and
    verified.
4.  **No placeholder implementation in a completed phase.** Do not leave
    `TODO`, mock data, hard-coded dashboard metrics, fake alerts, or
    empty functions in a phase marked complete. A clearly isolated
    development fixture is allowed only for unit tests.
5.  **Verify every integration boundary.** Test API → NiFi, NiFi →
    Kafka, Kafka → Spark, Spark → Parquet/PostgreSQL/Kafka alerts,
    PostgreSQL → Streamlit, and Airflow → Spark batch/PostgreSQL
    independently.
6.  **Use explicit schemas.** Spark must parse Kafka JSON with an
    explicit `StructType`; do not infer the streaming schema.
7.  **Use durable storage.** Kafka data, NiFi state, PostgreSQL data,
    Spark checkpoints, and the Parquet lake must be stored in named
    Docker volumes or explicitly mounted persistent directories.
8.  **Make writes restart-safe.** Use deterministic keys and idempotent
    upserts. Test stopping and restarting Spark; verify that duplicate
    database rows are not created.
9.  **Keep secrets out of Git.** `.env` is ignored. Commit
    `.env.example` with safe placeholders only.
10. **Dashboard reads PostgreSQL only.** Streamlit must not read Kafka,
    local CSV files, or Parquet directly.
11. **Do not overbuild before the core works.** First complete the
    mandatory streaming path. Then add hotspot/anomaly logic, Airflow,
    Kafka UI, and polish.
12. **Keep documentation current.** Update README, architecture
    diagrams, data dictionary, design decisions, and run instructions as
    implementation changes.
13. **Do not assume versions are compatible.** Pin and verify exact
    NiFi, Kafka, Spark, Scala, Java, Python, and Spark Kafka connector
    versions before building images.
14. **Use the actual project deadline and available machine capacity.**
    The DEPI brief states a deadline of Saturday, 28 November 2026.
    Prioritize a working end-to-end pipeline and required evidence over
    optional polish.
15. **If blocked, report the exact blocker and evidence.** Do not work
    around a failed requirement by silently dropping it.

## 0.2 Definition of a phase being complete

A phase is complete only when: - its code/configuration exists; - its
documented command runs; - its acceptance tests pass; - its output is
observable; - relevant logs/errors are checked; - persistent-state
behavior is understood; - README and evidence are updated; - no
unresolved critical TODO remains.

At the end of each phase, report: - files created/modified; - commands
executed; - tests and their results; - screenshots/evidence captured; -
known limitations; - exact next phase.

## 0.3 Conflict-resolution rule

If this blueprint conflicts with the original DEPI brief, satisfy the
brief first and document the discrepancy. If two implementation choices
conflict, choose the simplest reliable design that satisfies the
required behavior, then record the decision in
`docs/design/design_decisions.md`.

------------------------------------------------------------------------

# 1. Project overview

## 1.1 Business problem

Earthquake feeds continuously publish new event observations. Raw event
feeds alone do not provide a convenient operational view of: - current
earthquake activity; - strongest recent events; - geographic
concentrations of recorded events; - changes in event frequency by
area; - unusual increases compared with the platform's own historical
baseline; - data ingestion failures and pipeline health.

QuakeWatch converts these event records into a continuously updated
analytical product.

## 1.2 Product capabilities

### Mandatory core capabilities

-   Poll a live public API at least once per minute.
-   Assign every event a stable ID and event timestamp.
-   Ingest and validate records with NiFi.
-   Route valid events to a Kafka raw topic and invalid events to a DLQ
    topic.
-   Add `ingest_time` and `source` metadata.
-   Process events using Spark Structured Streaming in a container via
    `spark-submit`.
-   Parse JSON with an explicit schema.
-   Clean, enrich, deduplicate with a watermark, and compute at least
    one window aggregation.
-   Generate at least one alert rule and publish alerts to Kafka.
-   Write Bronze and Silver Parquet data.
-   Write live aggregates and alerts to PostgreSQL using `foreachBatch`.
-   Serve Streamlit from PostgreSQL only.
-   Provide live and history pages, at least four KPIs, two live charts,
    latest-alert table, two filters, and automatic refresh within ten
    seconds.
-   Use Docker Compose with named persistent volumes and health checks.
-   Provide required screenshots, architecture diagram, public GitHub
    repository, README, and LinkedIn post.

### Selected enhancements

-   Geographic grid-based hotspot analytics.
-   Regional activity anomaly detection against a historical baseline.
-   Data Quality & Pipeline Health dashboard page.
-   Kafka UI.
-   Airflow daily batch pipeline creating Gold analytics.
-   Optional 15-minute pipeline health DAG after the daily DAG works.

## 1.3 Important product limitation

QuakeWatch is an **observational analytics platform**. It reports events
published by USGS and analyzes recorded activity. It does not predict
earthquakes, estimate when an earthquake will occur, or replace official
emergency services or authoritative hazard assessments. Do not describe
an activity spike as a prediction of an impending earthquake.

------------------------------------------------------------------------

# 2. Technology stack and responsibilities

  -----------------------------------------------------------------------
  Technology              Responsibility          Required behavior
  ----------------------- ----------------------- -----------------------
  USGS Earthquake API     External event source   GeoJSON feed polled
                                                  every 60 seconds

  Python bridge/replayer  Deliver source events   Send one normalized
  (if used)               to NiFi                 event/request to NiFi
                                                  ListenHTTP

  Apache NiFi             Ingestion and           Fetch, split,
                          validation              normalize, validate,
                                                  enrich, route

  Apache Kafka (KRaft)    Event backbone          Raw, DLQ, and alerts
                                                  topics

  Apache Spark Structured Stream processing       Explicit schema,
  Streaming                                       cleaning, watermark,
                                                  aggregation, alerts,
                                                  sinks

  Parquet                 Data Lake               Bronze and Silver
                                                  streaming datasets;
                                                  Gold batch dataset

  PostgreSQL              Serving layer           Events, aggregates,
                                                  alerts, regional stats,
                                                  daily Gold

  Streamlit               Dashboard               Read PostgreSQL only

  Apache Airflow          Batch orchestration     Daily freshness check,
                                                  Spark batch, quality
                                                  checks, Gold
                                                  publication

  Docker Compose          Local deployment        One project network,
                                                  persistent volumes,
                                                  health checks
  -----------------------------------------------------------------------

## 2.1 Version compatibility

The DEPI brief's notes specify Kafka **4.3.1** and NiFi **2.12.0**. Use
these assignment versions where available. Before implementation, verify
the actual image tags and compatibility of the chosen Spark distribution
and its Kafka connector.

Record a version matrix in `docs/design/versions.md`:

  ------------------------------------------------------------------------
  Component                Selected version        Verified
  ------------------------ ----------------------- -----------------------
  Java runtime             To verify               No

  Python                   3.11 recommended for    No
                           project images unless   
                           dependency constraints  
                           require otherwise       

  NiFi                     2.12.0 per DEPI notes   No

  Kafka                    4.3.1 per DEPI notes    No

  Spark                    Choose and pin          No

  Scala binary version     Must match Spark        No
                           distribution            

  `spark-sql-kafka-0-10`   Must exactly match      No
                           Spark and Scala         

  PostgreSQL               Pin supported major     No
                           version                 

  Airflow                  Pin compatible version  No

  Streamlit                Pin tested version      No
  ------------------------------------------------------------------------

Do not invent a compatible connector coordinate. Confirm the exact Maven
artifact for the selected Spark/Scala versions and bake the connector
JAR into the Spark image. The Spark job must not need to download
dependencies at container startup.

For a local Kafka connection from NiFi, inspect the NiFi Kafka
connection service settings. The DEPI brief specifically warns that NiFi
2.12's `Kafka3ConnectionService` may default to SSL; set `PLAINTEXT` for
the local plaintext Kafka broker when that service is used.

------------------------------------------------------------------------

# 3. Source API and canonical event contract

## 3.1 USGS source

Use the USGS all-hour GeoJSON feed:

`https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/all_hour.geojson`

The endpoint contains events in the preceding hour. Poll it every 60
seconds, respect service guidance, handle timeouts and non-success HTTP
responses, and do not assume each response contains only new events.
Repeated events are expected and must be deduplicated downstream.

The API is an external dependency. Implement bounded retries with
backoff, request timeouts, logging, and a clear failure path. Do not let
a failed request silently look like an empty successful response.

## 3.2 GeoJSON structure

The response is a `FeatureCollection`. Each earthquake is a `Feature`: -
`id` is the event identifier; - `properties.mag` is magnitude; -
`properties.place` is a human-readable location description; -
`properties.time` is an epoch timestamp in milliseconds; -
`properties.type` is event type; - `properties.status` is review
status; - `geometry.coordinates` is `[longitude, latitude, depth_km]`.

Be careful: GeoJSON coordinate order is longitude first, latitude
second, depth third. Do not reverse longitude and latitude.

## 3.3 Canonical normalized event

NiFi should normalize one event into one JSON object with this contract:

  --------------------------------------------------------------------------
  Field            Type                            Required Meaning
  ---------------- ------------------ --------------------- ----------------
  `event_id`       string                               Yes Stable USGS
                                                            event ID

  `magnitude`      double                Yes for earthquake Reported
                                                      event magnitude

  `place`          string                                No Source location
                                                            description

  `longitude`      double                               Yes Longitude in
                                                            degrees

  `latitude`       double                               Yes Latitude in
                                                            degrees

  `depth_km`       double                                No Depth in
                                                            kilometers

  `event_time`     timestamp/string                     Yes Source event
                   ISO-8601 UTC                             time

  `event_type`     string                                No Source event
                                                            type

  `status`         string                                No Source review
                                                            status

  `source`         string                               Yes `USGS`

  `ingest_time`    timestamp/string                     Yes Time received by
                   ISO-8601 UTC                             pipeline
  --------------------------------------------------------------------------

Example only (not a real event):

``` json
{
  "event_id": "us7000example",
  "magnitude": 4.8,
  "place": "Example region",
  "longitude": 32.55,
  "latitude": 29.90,
  "depth_km": 12.5,
  "event_time": "2026-11-27T00:45:00Z",
  "event_type": "earthquake",
  "status": "reviewed",
  "source": "USGS",
  "ingest_time": "2026-11-27T00:46:00Z"
}
```

Use UTC consistently. Convert source epoch milliseconds to a timestamp
exactly once. Document timestamp precision and timezone.

## 3.4 Validation rules

At minimum: - `event_id` exists and is not blank. - `magnitude` is
numeric and finite. - `longitude` is numeric and within `[-180, 180]`. -
`latitude` is numeric and within `[-90, 90]`. - `event_time` is
parseable. - `depth_km`, when present, is numeric and non-negative. -
`source` is present. - JSON is syntactically valid.

Do not reject a record merely because optional `place`, `status`, or
`depth_km` is absent unless the data contract is deliberately changed
and documented.

For every invalid event, preserve: - original or normalized payload; -
`error_reason`; - `source`; - `ingest_time`; - a correlation/event
identifier if available.

------------------------------------------------------------------------

# 4. End-to-end data flow

## 4.1 Logical flow

``` text
USGS API
   |
   v
NiFi: InvokeHTTP / split / normalize / validate
   | valid                          | invalid
   v                                v
quake.raw                         quake.dlq
   |
   v
Spark Structured Streaming
   |
   +--> Bronze Parquet (raw normalized events)
   |
   +--> Silver Parquet (clean, deduplicated events)
   |
   +--> PostgreSQL (events and live aggregates)
   |
   +--> quake.alerts --> PostgreSQL alerts
   |
   +--> regional statistics / hotspot / anomaly results
                                      |
                                      v
                                Streamlit (PostgreSQL only)

Daily:
Airflow --> freshness check --> Spark batch on Silver
        --> Gold Parquet + PostgreSQL daily_gold
        --> SQL data quality checks
```

## 4.2 NiFi ingestion flow

Create one Process Group named `QuakeWatch_Ingestion`.

A practical processor design:

1.  `GenerateFlowFile` --- trigger a polling cycle at the configured
    interval.
2.  `InvokeHTTP` --- GET the USGS feed with connection/read timeouts.
3.  Handle response status and failure relationships separately.
4.  `SplitJson` or a suitable record-oriented split strategy --- split
    `features` into individual event records. Confirm the processor's
    JSONPath behavior against a real USGS response.
5.  Extract `id`, `properties`, and `geometry.coordinates`.
6.  Normalize source fields into the canonical contract. Use record
    processors/record paths where practical; use a carefully tested
    transformation if nested GeoJSON extraction is awkward.
7.  Convert epoch milliseconds to ISO-8601 UTC or a consistent timestamp
    representation.
8.  Add `ingest_time` and `source=USGS`.
9.  Validate using `ValidateRecord` or equivalent record validation.
10. Route valid records to `quake.raw`.
11. Route invalid records to `quake.dlq` with an error reason and
    preserved payload.
12. Route processor failures to retry/failure queues; do not discard
    FlowFiles.
13. Configure back pressure and queue limits.
14. Export the NiFi flow definition to `config/nifi/flow.json` (or the
    assignment's required `nifi/flow.json` path; choose one canonical
    path and document it).

**Kafka key:** `event_id`. The key is for stable event
identity/partition routing; it does not replace Spark deduplication.

**NiFi evidence:** running canvas with queue counts, Data Provenance for
one event, and visible valid/DLQ routing.

### Alternative bridge pattern

If direct polling in NiFi proves unsuitable, use a small Python bridge
container that polls USGS and POSTs one event at a time to NiFi
`ListenHTTP`. This is an alternative ingestion design, not a second
simultaneous source path. Keep the bridge small, with timeouts, retries,
UTC timestamps, and graceful shutdown. Do not send a full
FeatureCollection if the NiFi flow expects one event per request.

## 4.3 Kafka topics

Create topics explicitly through an initialization script or init
container. Do not rely on broker auto-creation.

  Topic              Partitions   Starting retention Purpose
  ---------------- ------------ -------------------- -----------------------------------------
  `quake.raw`                 3               3 days Valid normalized events
  `quake.dlq`                 1               7 days Invalid records and validation failures
  `quake.alerts`              3               7 days Generated alerts

These retention values are initial project choices, not USGS
requirements. Verify topic configuration after creation and document the
disk trade-off.

Use `event_id` as the key for raw events. For alert messages, use a
stable event or grid/window key as appropriate. Ensure alert IDs are
deterministic.

Provide scripts to: - create topics; - describe topics and partitions; -
inspect retention; - consume sample raw messages; - consume DLQ
messages; - consume alert messages.

## 4.4 Spark Structured Streaming

Run the application using `spark-submit` in a dedicated container, not a
notebook.

Required processing: 1. Read `quake.raw` with `readStream`. 2. Parse the
Kafka value using explicit `StructType` and `from_json`. 3. Preserve
Kafka metadata needed for debugging, including topic, partition, offset,
and Kafka timestamp where useful. 4. Cast and normalize types. 5.
Validate required fields and coordinates. 6. Drop duplicates by
`event_id` using a watermark. 7. Enrich with derived columns such as
event date, UTC hour, and geographic grid cell. 8. Calculate at least
one event-time window aggregation with `withWatermark`. 9. Apply alert
rules. 10. Write Bronze and Silver Parquet. 11. Write live aggregates
and alerts to PostgreSQL with `foreachBatch`. 12. Publish alerts to
`quake.alerts`. 13. Give every streaming query a distinct persistent
checkpoint location.

Suggested initial values: - polling interval: 60 seconds; -
deduplication watermark: 2 hours; - aggregation window: 5 minutes; -
aggregation slide: 1 minute.

These are starting values and must be validated with the observed feed
volume and event lateness. A watermark is a state-management boundary,
not a promise that all arbitrarily late events are retained.

### Query/checkpoint design

Use separate streaming queries where sinks have different semantics, for
example: - Bronze writer; - Silver writer; - serving/aggregate writer; -
alert writer.

Each query must have its own checkpoint directory, such as:

``` text
/checkpoints/bronze
/checkpoints/silver
/checkpoints/serving
/checkpoints/alerts
```

Do not share checkpoint paths between queries. Do not delete checkpoints
casually. If a query's schema or stateful logic changes incompatibly,
document the migration/reset procedure and the data-replay consequences.

### Event-time and aggregation design

Use event time (`event_time`) for event-time windows, not ingestion
time, unless a specific metric intentionally measures ingestion
behavior.

Example aggregation dimensions: - five-minute window start/end; -
geographic grid cell.

Metrics: - event count; - average magnitude; - maximum magnitude; -
average depth.

For an initial grid, round latitude/longitude to a documented precision
or calculate a stable cell identifier. A simple rounded grid is
acceptable for this project but is not a formal seismic zone boundary.
Keep the cell precision configurable and consistent between streaming
and batch jobs.

### Alert rules

Implement deterministic rules first:

  ---------------------------------------------------------------------------
  Rule                    Example condition       Alert type
  ----------------------- ----------------------- ---------------------------
  Strong event            magnitude \>= 4.5       `STRONG_EARTHQUAKE`

  Major event             magnitude \>= 6.0       `MAJOR_EARTHQUAKE`

  Regional activity spike baseline anomaly score  `REGIONAL_ACTIVITY_SPIKE`
                          exceeds configured      
                          threshold               

  Hotspot                 configured              `SEISMIC_HOTSPOT`
                          event-density/count     
                          criterion               
  ---------------------------------------------------------------------------

Thresholds are project-configurable examples, not official hazard
classifications. Label them as analytical rules in the UI.

Generate deterministic alert IDs. Example design: - event-level alert:
hash of `alert_type + event_id`; - window-level alert: hash of
`alert_type + grid_cell + window_start`.

This prevents repeated processing of the same logical alert from
creating new database rows.

### Anomaly detection

Use a baseline per geographic grid cell, based on previously observed
counts for comparable windows.

A simple initial score:

`z_score = (current_count - historical_mean) / historical_stddev`

Safeguards: - do not calculate a z-score if historical sample count is
insufficient; - handle zero standard deviation; - do not label a cell
anomalous solely because no baseline exists; - use a documented fallback
rule during warm-up; - expose baseline sample count and score in
analytics; - avoid implying that a statistical activity spike predicts a
future earthquake.

A rolling baseline can be generated from stored aggregates or maintained
in a dedicated analytical table. Keep the baseline logic deterministic
and testable.

## 4.5 Data Lake

Use Parquet.

``` text
data_lake/
  bronze/
    event_date=YYYY-MM-DD/
      part-*.parquet
  silver/
    event_date=YYYY-MM-DD/
      part-*.parquet
  gold/
    event_date=YYYY-MM-DD/
      part-*.parquet
```

-   **Bronze:** normalized events as received from the raw topic, before
    business cleaning/deduplication. Retain source metadata and Kafka
    metadata when practical.
-   **Silver:** valid, typed, deduplicated, enriched events.
-   **Gold:** daily analytical aggregates generated by the
    Airflow-triggered batch job.

Partition by event date. Avoid partitioning by high-cardinality
`event_id`. Small-file compaction is optional after the core pipeline
works.

## 4.6 PostgreSQL serving layer

Create a dedicated database `quakewatch_db`. Do not reuse another tool's
internal database.

The Streamlit application reads from PostgreSQL only. Spark writes to
PostgreSQL; Airflow writes the Gold results.

------------------------------------------------------------------------

# 5. PostgreSQL schema

Use migrations or ordered SQL initialization scripts. Add constraints
and indexes. Ensure upserts match the primary/unique keys.

## 5.1 `earthquake_events`

Stores the latest accepted normalized representation of each source
event.

``` sql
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
    CONSTRAINT chk_event_depth CHECK (depth_km IS NULL OR depth_km >= 0)
);

CREATE INDEX IF NOT EXISTS idx_earthquake_events_time
    ON earthquake_events (event_time DESC);

CREATE INDEX IF NOT EXISTS idx_earthquake_events_magnitude
    ON earthquake_events (magnitude DESC);

CREATE INDEX IF NOT EXISTS idx_earthquake_events_place
    ON earthquake_events (place);
```

Use `INSERT ... ON CONFLICT (event_id) DO UPDATE` with a clear
source-update policy. Do not overwrite a newer source observation with
an older one. If source updates are not needed, use `DO NOTHING` and
document the choice.

## 5.2 `earthquake_aggregates`

Stores event-time window statistics per geographic grid cell.

``` sql
CREATE TABLE IF NOT EXISTS earthquake_aggregates (
    window_start     TIMESTAMPTZ NOT NULL,
    window_end       TIMESTAMPTZ NOT NULL,
    grid_cell        VARCHAR(100) NOT NULL,
    event_count      INTEGER NOT NULL,
    avg_magnitude    DOUBLE PRECISION,
    max_magnitude    DOUBLE PRECISION,
    avg_depth        DOUBLE PRECISION,
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (window_start, window_end, grid_cell)
);

CREATE INDEX IF NOT EXISTS idx_aggregates_window_end
    ON earthquake_aggregates (window_end DESC);
```

## 5.3 `earthquake_alerts`

``` sql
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
```

`event_id` can reference `earthquake_events(event_id)` if insert
ordering is guaranteed or handled safely. If not, omit the foreign key
initially and document why. Do not create a constraint that causes
streaming writes to fail due to sink ordering.

## 5.4 `regional_statistics`

``` sql
CREATE TABLE IF NOT EXISTS regional_statistics (
    window_start       TIMESTAMPTZ NOT NULL,
    grid_cell          VARCHAR(100) NOT NULL,
    event_count        INTEGER NOT NULL,
    avg_magnitude      DOUBLE PRECISION,
    max_magnitude      DOUBLE PRECISION,
    anomaly_score      DOUBLE PRECISION,
    baseline_samples  INTEGER,
    is_hotspot         BOOLEAN NOT NULL DEFAULT FALSE,
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (window_start, grid_cell)
);
```

## 5.5 `daily_gold`

``` sql
CREATE TABLE IF NOT EXISTS daily_gold (
    event_date       DATE NOT NULL,
    grid_cell        VARCHAR(100) NOT NULL,
    total_events     BIGINT NOT NULL,
    avg_magnitude    DOUBLE PRECISION,
    max_magnitude    DOUBLE PRECISION,
    min_magnitude    DOUBLE PRECISION,
    total_alerts     BIGINT NOT NULL DEFAULT 0,
    generated_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (event_date, grid_cell)
);
```

## 5.6 Optional `pipeline_metrics`

Recommended for the Data Quality & Pipeline Health page. It can record
periodic health snapshots from a small monitoring process or scheduled
job.

``` sql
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
```

Do not fabricate Spark input rates or Kafka lag. Only show metrics that
are actually collected. If a metric is unavailable, show `N/A`.

## 5.7 Idempotency and sink semantics

Use: - primary keys and deterministic IDs; - `INSERT ... ON CONFLICT`; -
transaction boundaries per micro-batch; - stable batch processing
logic; - persistent checkpoints per streaming query.

A multi-sink streaming application is not automatically an atomic
exactly-once transaction across Kafka, Parquet, and PostgreSQL. Design
for idempotent reprocessing and explicitly test restart behavior. Do not
claim global exactly-once semantics unless proven by the implementation.

------------------------------------------------------------------------

# 6. Advanced intelligence logic

## 6.1 Geographic grid

Create a deterministic grid cell from rounded coordinates, for example:

`grid_cell = round(latitude, precision) + "_" + round(longitude, precision)`

The precision must be configured once and shared by streaming and batch
jobs. Document the approximate cell size/limitations. A
latitude/longitude rounded grid is a simple spatial grouping technique,
not equal-area geometry and not a geological fault-zone model.

## 6.2 Hotspot logic

A hotspot is an area with unusually high observed event density/count
during a defined time window, according to QuakeWatch's own configurable
analytical rule.

Possible initial criteria: - minimum event count in a five-minute
window; - count above a configurable percentile or historical
threshold; - minimum number of baseline observations.

Avoid selecting thresholds without inspecting actual feed volume.
Calibrate them on collected data and document the chosen parameters. The
UI should show the time window and criteria used.

## 6.3 Regional anomaly logic

Use historical counts per grid cell and comparable time window. Track: -
current count; - baseline mean; - baseline standard deviation; -
z-score; - baseline sample count; - anomaly status.

Handle sparse cells and zero variance. During early startup, show
"baseline warming up" rather than false anomalies.

## 6.4 Alert severity

Use UI labels such as `INFO`, `WARNING`, and `CRITICAL` only as
product-defined display severity. Do not imply official emergency
severity. State the configured rule in each alert's details.

------------------------------------------------------------------------

# 7. Streamlit dashboard specification

## 7.1 Design system

Use a consistent dark theme:

  Token            Color
  ---------------- -----------
  Background       `#0B1120`
  Surface/cards    `#111C30`
  Primary accent   `#22D3EE`
  Warning          `#F59E0B`
  Critical         `#EF4444`
  Main text        `#E5E7EB`
  Muted text       `#94A3B8`

Design principles: - professional, information-dense but readable; -
clear visual hierarchy; - consistent spacing and typography; - no
unnecessary tool logos or decorative clutter; - responsive layout; -
accessible contrast; - map markers encode magnitude or event category
consistently; - include timestamps and timezone labels.

## 7.2 Required pages

### Page 1 --- Global Overview (Live)

-   At least four KPI cards:
    -   event count in last hour;
    -   strongest magnitude in selected range;
    -   active hotspots;
    -   alerts in selected range.
-   Interactive world map of recent events.
-   At least two live charts, e.g. event count over time and magnitude
    distribution.
-   Latest alerts table.
-   Latest events table.
-   Last successful data timestamp.
-   Automatic refresh every ten seconds or less.

### Page 2 --- Seismic Intelligence

-   magnitude distribution;
-   depth distribution or depth-vs-magnitude scatter;
-   regional activity ranking;
-   hotspot map;
-   anomaly timeline;
-   explain the grid and anomaly criteria.

### Page 3 --- Alerts Center

-   latest alerts;
-   alert type and display severity;
-   event/grid location;
-   detected time;
-   rule description;
-   filters by type, severity, and time range.

### Page 4 --- Historical Analytics

-   daily event counts;
-   daily average and maximum magnitude;
-   most active grid cells;
-   daily Gold metrics;
-   date range filter;
-   compare selected periods where supported by data.

### Page 5 --- Data Quality & Pipeline Health

-   valid/invalid counts if persisted;
-   DLQ counts by reason;
-   last ingestion timestamp;
-   freshness status;
-   actual processing/throughput metrics if collected;
-   clear `N/A` for unavailable metrics;
-   no fake or hard-coded system health values.

## 7.3 Dashboard data access

Create one PostgreSQL access module with: - connection pooling or safe
connection lifecycle; - parameterized SQL; - explicit query timeouts; -
`st.cache_data` with a short TTL; - safe handling of empty tables and
database outages.

All pages must query PostgreSQL. Do not import Kafka clients or Spark
sessions into the dashboard.

Use Streamlit's supported automatic refresh approach, such as
`st.fragment(run_every=...)` where supported by the pinned Streamlit
version, or a tested auto-refresh component. Verify the exact API
against the selected version.

## 7.4 Filters

At least two filters are required. Recommended: - date/time range; -
magnitude range; - grid cell/region; - alert type; - event status.

All SQL must use parameters. Do not concatenate raw user filter values
into SQL strings.

------------------------------------------------------------------------

# 8. Airflow daily batch enhancement

## 8.1 DAG

DAG ID: `quakewatch_daily_analytics`

Schedule: `@daily`

Set `catchup=False`. Define timezone and logical-date handling
explicitly. The batch task should process the previous completed UTC
day, not "whatever date the worker happens to think it is."

Required task sequence:

1.  **Freshness check**
    -   query the latest successfully processed event timestamp in
        PostgreSQL;
    -   fail if the newest event is older than ten minutes, as specified
        by the DEPI brief;
    -   distinguish "no events yet" from a healthy stream.
2.  **Spark batch job**
    -   read the previous day's Silver Parquet partition;
    -   validate that the expected input partition exists;
    -   compute daily regional statistics.
3.  **Gold output**
    -   write Gold Parquet partition;
    -   upsert results into PostgreSQL `daily_gold`.
4.  **Data quality checks**
    -   row count greater than zero when data is expected;
    -   no null grid keys;
    -   numeric values within valid ranges;
    -   add checks for duplicate keys and consistency where practical.

At least one task must have retries. Configure retry delay and sensible
failure logging.

## 8.2 Idempotent batch behavior

Re-running a DAG for the same logical date must not duplicate Gold
records. Use `(event_date, grid_cell)` as the key and upsert. Write
Parquet to a controlled partition path and define how reruns replace or
reconcile that partition. Avoid leaving conflicting partial output.

## 8.3 Optional health DAG

Only after the daily DAG succeeds: - schedule every 15 minutes; - check
latest ingestion freshness; - optionally detect stalled processing; -
optionally compact small Parquet files.

Do not make compaction a prerequisite for core pipeline correctness.

------------------------------------------------------------------------

# 9. Repository structure

Use this structure unless the existing repository has a strong reason to
differ. Keep paths consistent with Docker Compose and documentation.

``` text
QuakeWatch/
├── docker-compose.yaml
├── .env
├── .env.example
├── .gitignore
├── README.md
├── pyproject.toml
│
├── docs/
│   ├── architecture/
│   │   ├── architecture.png
│   │   ├── data_flow.png
│   │   └── database_schema.png
│   ├── design/
│   │   ├── project_blueprint.md
│   │   ├── data_dictionary.md
│   │   ├── design_decisions.md
│   │   └── versions.md
│   └── screenshots/
│
├── config/
│   ├── kafka/
│   │   └── topics.sh
│   ├── spark/
│   │   └── spark-defaults.conf
│   └── nifi/
│       └── flow.json
│
├── ingestion/
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── usgs_client.py
│   ├── event_normalizer.py
│   └── main.py
│
├── spark/
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── jobs/
│   │   ├── streaming_job.py
│   │   ├── daily_batch.py
│   │   └── health_metrics.py
│   ├── schemas/
│   │   └── earthquake_schema.py
│   ├── transformations/
│   │   ├── cleaning.py
│   │   ├── deduplication.py
│   │   ├── aggregations.py
│   │   ├── geospatial.py
│   │   └── intelligence.py
│   └── utils/
│       ├── kafka_utils.py
│       ├── postgres_utils.py
│       └── checkpoint_utils.py
│
├── database/
│   ├── init/
│   │   └── 001_create_tables.sql
│   └── queries/
│       ├── dashboard_queries.sql
│       ├── historical_queries.sql
│       └── quality_checks.sql
│
├── airflow/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── dags/
│       ├── quakewatch_daily_analytics.py
│       └── quakewatch_health_monitor.py
│
├── dashboard/
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── app.py
│   ├── pages/
│   │   ├── 1_Global_Overview.py
│   │   ├── 2_Seismic_Intelligence.py
│   │   ├── 3_Alerts_Center.py
│   │   ├── 4_Historical_Analytics.py
│   │   └── 5_Data_Quality.py
│   ├── components/
│   │   ├── kpi_cards.py
│   │   ├── earthquake_map.py
│   │   ├── charts.py
│   │   └── alert_table.py
│   ├── services/
│   │   └── database.py
│   └── utils/
│       ├── filters.py
│       └── formatting.py
│
├── scripts/
│   ├── create_topics.sh
│   ├── init_database.sh
│   ├── health_check.sh
│   └── smoke_test.sh
│
└── tests/
    ├── unit/
    │   ├── test_normalizer.py
    │   ├── test_validation.py
    │   ├── test_transformations.py
    │   └── test_intelligence.py
    └── integration/
        ├── test_kafka_flow.py
        ├── test_postgres_writes.py
        └── test_restart_idempotency.py
```

The exact layout may be refined during implementation, but do not create
redundant modules or leave dead files. If the assignment specifically
requires the NiFi export at `nifi/flow.json`, use that path instead of
`config/nifi/flow.json` and update all references.

------------------------------------------------------------------------

# 10. Docker Compose and operations

## 10.1 Required services

At minimum: - Kafka in KRaft mode; - Kafka topic-init service; - NiFi; -
PostgreSQL; - Spark runtime/streaming job; - Streamlit; - USGS bridge
only if using ListenHTTP; - Airflow as an enhancement; - Kafka UI as an
enhancement.

A Spark master/worker deployment is optional; a single Spark runtime can
be simpler for a small local project. Choose one topology and document
it. Do not add unnecessary containers.

## 10.2 Ports

Suggested host ports (verify image defaults and avoid collisions): -
NiFi: `8443`; - Streamlit: `8501`; - Kafka UI: `8081`; - Airflow:
`8080`; - PostgreSQL: `5432` (optional host exposure); - Kafka: internal
`9092`; expose a separate listener only if host tools need it.

Use Docker service DNS names from containers, e.g. `kafka:9092`, not
`localhost:9092`. `localhost` inside a container refers to that
container itself.

## 10.3 Volumes

Create persistent named volumes for: - Kafka data; - NiFi
state/database/content/provenance as appropriate to the selected
image; - PostgreSQL data; - Spark checkpoints; - Parquet data lake; -
Airflow logs/config data as needed.

Verify the actual mount paths against the pinned images. Do not assume
image paths without checking their documentation.

## 10.4 Health checks and startup ordering

-   Add Kafka health check using a command available in the selected
    image.
-   Add PostgreSQL health check using `pg_isready`.
-   Use `depends_on` with health conditions where supported by the
    Compose implementation.
-   Topic initialization must wait for Kafka readiness and exit
    successfully only after topics are created/verified.
-   Spark streaming job must wait for Kafka and PostgreSQL readiness.
-   Streamlit should retry a transient database startup failure rather
    than crash-looping indefinitely.
-   NiFi may require additional startup time; do not use a simplistic
    fixed sleep as the only readiness mechanism.

## 10.5 Resource profile

The original assignment notes that an 8 GB RAM machine needs small NiFi
and Spark memory settings and recommends stopping services not currently
needed during development.

Start with a minimal profile: - Kafka; - NiFi; - PostgreSQL; - one Spark
process; - Streamlit.

Start Airflow and Kafka UI only when needed, possibly through Compose
profiles. Monitor actual memory usage and reduce parallel services
during development. Memory values must be measured on the target
machine; do not promise that a fixed allocation works everywhere.

## 10.6 Environment variables

Provide `.env.example`, for example:

``` env
POSTGRES_DB=quakewatch_db
POSTGRES_USER=quakewatch
POSTGRES_PASSWORD=replace_me

KAFKA_BOOTSTRAP_SERVERS=kafka:9092
USGS_API_URL=https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/all_hour.geojson
POLL_INTERVAL_SECONDS=60

SPARK_CHECKPOINT_ROOT=/checkpoints
DATA_LAKE_ROOT=/data_lake

GRID_PRECISION=1
DEDUP_WATERMARK=2 hours
WINDOW_DURATION=5 minutes
WINDOW_SLIDE=1 minute

STRONG_EVENT_MAGNITUDE=4.5
MAJOR_EVENT_MAGNITUDE=6.0
ANOMALY_Z_THRESHOLD=3.0
```

These are configuration examples. Validate values and parsing. Keep
secrets in `.env`, never in source code, Dockerfiles, screenshots, or
Git history.

------------------------------------------------------------------------

# 11. Testing strategy

Testing is required at unit, integration, end-to-end, and recovery
levels.

## 11.1 Unit tests

Test: - GeoJSON feature normalization; - coordinate order and range; -
epoch milliseconds conversion to UTC; - null/optional field handling; -
malformed JSON rejection; - schema validation; - grid cell
determinism; - aggregation calculations; - anomaly warm-up and
zero-variance handling; - deterministic alert ID generation; - SQL
parameter construction and query helpers.

Use fixed test fixtures. Clearly label fixtures as test data, not live
USGS events.

## 11.2 Integration tests

Test: 1. NiFi can fetch a real USGS response. 2. NiFi splits the
response into individual events. 3. Valid events appear in `quake.raw`.
4. Invalid test events appear in `quake.dlq` with reasons. 5. Spark
consumes raw events. 6. Spark writes Bronze and Silver Parquet. 7. Spark
upserts event/aggregate records to PostgreSQL. 8. Alert records appear
in `quake.alerts` and PostgreSQL. 9. Streamlit pages query PostgreSQL
and handle empty datasets. 10. Airflow can read Silver, write Gold, and
pass SQL checks.

## 11.3 End-to-end smoke test

Create `scripts/smoke_test.sh` (or equivalent cross-platform script)
that checks: - required containers healthy; - Kafka topics exist; - at
least one event has been ingested within the expected interval, when the
external API is reachable; - event table has records; - aggregates are
present once enough events have arrived; - dashboard health endpoint or
HTTP page responds; - Airflow DAG is discoverable when Airflow profile
is enabled.

Do not make external API availability the only test of internal
correctness. Use a clearly marked test event path for deterministic
integration testing, but keep it separate from the production USGS
source.

## 11.4 Restart resilience test

Required evidence: 1. Record PostgreSQL row counts and selected primary
keys. 2. Stop only the Spark streaming container. 3. Restart it with the
same persistent checkpoints and volumes. 4. Allow it to resume. 5.
Compare row counts and keys. 6. Verify no duplicate event or alert
primary keys. 7. Verify checkpoints still exist. 8. Explain observed
behavior in README.

Also test a controlled replay/reprocessing scenario if practical.
Distinguish checkpoint recovery from replaying the same input from the
beginning.

## 11.5 Failure tests

Test: - USGS API timeout/HTTP failure; - malformed JSON; - missing
required field; - Kafka temporarily unavailable; - PostgreSQL
temporarily unavailable; - Spark restart; - invalid coordinates; -
duplicate event ID; - empty historical partition in Airflow.

Every failure must be visible in logs or a failure/DLQ path. Avoid
silent drops.

------------------------------------------------------------------------

# 12. Required evidence and submission checklist

The DEPI brief requires full-screen desktop screenshots with taskbar and
clock visible, not cropped. Capture genuine evidence from the running
project.

Create `docs/screenshots/` or the assignment's required `screenshots/`
directory and include:

1.  NiFi canvas with processors running and queue counts visible.
2.  NiFi Data Provenance showing one event's lineage.
3.  Kafka topic list.
4.  `quake.raw` topic description including partitions.
5.  Kafka console consumer showing raw events.
6.  Kafka console consumer showing DLQ events (use a controlled invalid
    test record if no live invalid record occurs).
7.  Spark UI Structured Streaming tab showing input and processing
    rates, if available in the selected topology.
8.  Data Lake Bronze folders.
9.  Data Lake Silver folders partitioned by date.
10. PostgreSQL live aggregates query results.
11. PostgreSQL alerts query results.
12. Restart resilience evidence: counts/keys before and after.
13. Docker containers running.
14. Streamlit Live page.
15. Streamlit History page with filters applied.
16. Airflow successful DAG run with tasks green.
17. PostgreSQL Gold results.

The DEPI brief requires a public GitHub repository containing: -
`docker-compose.yaml`; - Dockerfiles; - NiFi flow JSON; - topic creation
script; - Spark jobs; - Streamlit app; - SQL schema; - bridge/replayer
if used; - `.env.example`; - architecture diagram; - README with run
steps, UI ports, design decisions, and restart/deduplication behavior.

Never commit `.env`, credentials, private keys, or real secrets.

## LinkedIn post

Write the post in your own words. Cover: - business problem; - USGS
source; - NiFi → Kafka → Spark pipeline; - Bronze/Silver/Gold storage; -
PostgreSQL and Streamlit; - Airflow batch orchestration; - lessons
learned; - GitHub repository link.

The DEPI brief asks you to mention instructor Mohamed Abdullah and DEPI.

------------------------------------------------------------------------

# 13. Phase-by-phase implementation plan

Implement phases in this order. Do not skip acceptance criteria.

## Phase 0 --- Repository and environment audit

### Tasks

-   inspect current working directory and Git status;
-   identify OS, Docker version, Docker daemon availability, and
    available memory;
-   check port conflicts;
-   create or verify repository;
-   create `.gitignore`;
-   create `.env.example`;
-   establish version matrix;
-   document architecture and design decisions.

### Acceptance criteria

-   clean, understandable repository;
-   Docker daemon accessible;
-   versions pinned or explicitly marked pending verification;
-   no secrets committed;
-   project can proceed without overwriting unrelated work.

## Phase 1 --- Infrastructure foundation

### Tasks

-   write Docker Compose for Kafka KRaft, PostgreSQL, and NiFi;
-   configure internal Docker network;
-   configure named volumes;
-   add Kafka and PostgreSQL health checks;
-   create topic-init script/container;
-   create `quake.raw`, `quake.dlq`, `quake.alerts`;
-   verify partitions and retention;
-   verify services can communicate using service DNS.

### Acceptance criteria

-   Kafka and PostgreSQL healthy;
-   NiFi UI reachable;
-   all topics exist with intended partition counts;
-   topic configuration is verified;
-   data survives container restart.

## Phase 2 --- USGS ingestion through NiFi

### Tasks

-   configure scheduled USGS polling;
-   call API with timeouts and error handling;
-   split FeatureCollection into one event per FlowFile/record;
-   normalize GeoJSON fields;
-   correctly map `[longitude, latitude, depth]`;
-   convert epoch milliseconds to UTC;
-   add `source` and `ingest_time`;
-   validate canonical schema;
-   route valid events to raw topic;
-   route invalid events to DLQ;
-   configure retries, back pressure, and failure relationships;
-   export NiFi flow JSON.

### Acceptance criteria

-   multiple individual events appear in `quake.raw`;
-   a deliberately malformed event reaches `quake.dlq`;
-   raw records conform to the canonical contract;
-   no event is silently discarded;
-   Data Provenance can trace an event;
-   flow JSON is exported and committed.

## Phase 3 --- Spark streaming core

### Tasks

-   build Spark Docker image;
-   include exact compatible Kafka connector JAR;
-   define explicit `StructType`;
-   read Kafka raw topic;
-   parse JSON using `from_json`;
-   clean and cast columns;
-   validate coordinates and required fields;
-   add derived date/hour/grid columns;
-   watermark and deduplicate by `event_id`;
-   implement event-time window aggregation;
-   write Bronze and Silver Parquet;
-   create separate checkpoint paths;
-   implement PostgreSQL `foreachBatch` upserts;
-   implement alert rules and Kafka alert output.

### Acceptance criteria

-   Spark runs using `spark-submit` in a container;
-   no schema inference;
-   Bronze and Silver files are created;
-   aggregation rows appear in PostgreSQL;
-   alert events appear in Kafka and PostgreSQL;
-   each query has its own persistent checkpoint;
-   restart test shows no duplicate database records.

## Phase 4 --- Advanced intelligence

### Tasks

-   finalize grid-cell precision;
-   compute regional activity windows;
-   implement hotspot criteria;
-   create historical baseline data;
-   implement anomaly score with warm-up and zero-variance safeguards;
-   generate deterministic alert IDs;
-   persist regional statistics and alert explanations;
-   test with deterministic fixtures and observed data.

### Acceptance criteria

-   hotspot results are reproducible;
-   anomaly results expose baseline sample count and score;
-   no anomaly is claimed without a usable baseline;
-   alert IDs remain stable on reprocessing;
-   dashboard can explain why each result was produced.

## Phase 5 --- Streamlit dashboard

### Tasks

-   create PostgreSQL service layer;
-   implement parameterized SQL queries;
-   implement dark theme;
-   build Global Overview;
-   build Seismic Intelligence;
-   build Alerts Center;
-   build Historical Analytics;
-   build Data Quality & Pipeline Health;
-   add at least two filters;
-   add live auto-refresh at ten seconds or less;
-   add short-TTL `st.cache_data`;
-   handle empty states and database outages.

### Acceptance criteria

-   Streamlit opens at `http://localhost:8501`;
-   it reads PostgreSQL only;
-   at least four KPI cards;
-   at least two live charts;
-   latest alerts table;
-   history charts over days;
-   filters work;
-   live refresh works;
-   no fake metrics or hard-coded live results.

## Phase 6 --- Airflow daily batch

### Tasks

-   add Airflow service/profile;
-   configure metadata database/executor according to selected local
    setup;
-   create daily DAG with `catchup=False`;
-   implement freshness check;
-   run Spark batch over previous UTC day's Silver partition;
-   write Gold Parquet;
-   upsert `daily_gold`;
-   implement at least three SQL data quality checks;
-   configure retries;
-   show Gold data in History page.

### Acceptance criteria

-   DAG is visible and runs successfully;
-   freshness failure is meaningful;
-   Spark batch reads the correct date partition;
-   rerun does not duplicate Gold rows;
-   all quality checks pass on valid data;
-   Gold metrics appear in dashboard.

## Phase 7 --- Operational hardening and delivery

### Tasks

-   add Kafka UI if useful;
-   verify all Docker health checks and dependencies;
-   test cold start with `docker compose up -d --build`;
-   test service restart and persistent volumes;
-   test failure scenarios;
-   collect every required screenshot;
-   create architecture/data-flow/database diagrams;
-   finish README;
-   remove secrets and temporary files;
-   run repository security and configuration review;
-   prepare LinkedIn post.

### Acceptance criteria

-   one documented Compose command starts the project;
-   all required UIs are reachable;
-   data persists across restarts;
-   required screenshots exist and are genuine;
-   public GitHub repository is ready;
-   README supports a clean setup from scratch.

------------------------------------------------------------------------

# 14. Operational commands and developer workflow

Use commands appropriate to the actual Docker Compose version and host
OS. Verify before destructive commands.

Typical commands:

``` bash
# Build and start
docker compose up -d --build

# Inspect service state
docker compose ps

# Follow logs
docker compose logs -f nifi
docker compose logs -f kafka
docker compose logs -f spark-streaming
docker compose logs -f streamlit

# Restart one service
docker compose restart spark-streaming

# Stop services without deleting persistent volumes
docker compose down

# WARNING: destructive to named volumes and stored data
# Do not run unless the user explicitly approves data deletion.
docker compose down -v
```

Never run `docker compose down -v`, volume deletion, database reset, or
checkpoint deletion without explicit approval and a clear explanation of
data loss.

------------------------------------------------------------------------

# 15. Known risks and mitigations

  -----------------------------------------------------------------------
  Risk                                Mitigation
  ----------------------------------- -----------------------------------
  Same event appears in multiple USGS Spark event-ID deduplication and
  polls                               database primary key

  API unavailable                     retries, timeout, visible failure
                                      logging, last-success timestamp

  Malformed GeoJSON                   validation and DLQ

  NiFi/Kafka protocol mismatch        verify local PLAINTEXT
                                      configuration

  Connector/JAR incompatibility       exact Spark/Scala connector match,
                                      image build test

  Container DNS confusion             use Compose service names, not
                                      localhost

  Checkpoint loss                     persistent named volumes and
                                      documented backup/reset

  PostgreSQL duplicate writes         deterministic keys and upserts

  Multiple sinks partially succeed    idempotent sink logic and recovery
                                      tests

  Small Parquet files                 optional scheduled compaction after
                                      core works

  Sparse regional baseline            warm-up state and fallback rule

  Grid distortion                     document approximate grid
                                      limitations

  Insufficient historical data        build baseline over time; do not
                                      fake historical records

  Machine memory pressure             minimal service profile, measured
                                      memory tuning

  Dashboard staleness                 short TTL, refresh indicator,
                                      freshness status

  Airflow reruns                      deterministic date partitions and
                                      upsert keys
  -----------------------------------------------------------------------

------------------------------------------------------------------------

# 16. Final quality gate

Before declaring QuakeWatch complete, answer every question below with
evidence.

## Data source and ingestion

-   [ ] Is the USGS endpoint configured and polled at least once per
    minute?
-   [ ] Is every event assigned a stable ID and event timestamp?
-   [ ] Are GeoJSON coordinates mapped in the correct order?
-   [ ] Are source and ingestion timestamps present?
-   [ ] Are invalid records preserved in DLQ?

## Kafka

-   [ ] Is Kafka running in KRaft mode without ZooKeeper?
-   [ ] Are all three topics explicitly created?
-   [ ] Does raw have at least three partitions?
-   [ ] Is raw retention configured and documented?
-   [ ] Are message keys documented?

## Spark

-   [ ] Does the job run via `spark-submit` in a container?
-   [ ] Is the schema explicit?
-   [ ] Are types cleaned and derived fields added?
-   [ ] Is event deduplication watermark-based?
-   [ ] Is there an event-time window aggregation?
-   [ ] Are Bronze and Silver written?
-   [ ] Are PostgreSQL and Kafka alert sinks populated?
-   [ ] Does each query have its own persistent checkpoint?

## PostgreSQL

-   [ ] Is it a dedicated project database?
-   [ ] Are primary keys defined?
-   [ ] Are writes idempotent?
-   [ ] Are aggregate and alert tables populated?
-   [ ] Does restart avoid duplicate rows?

## Streamlit

-   [ ] Does it read PostgreSQL only?
-   [ ] Does it open on port 8501?
-   [ ] Does Live refresh within ten seconds?
-   [ ] Are there at least four KPI cards?
-   [ ] Are there at least two live charts?
-   [ ] Is there a latest-alert table?
-   [ ] Does History have at least two daily charts?
-   [ ] Are there at least two working filters?
-   [ ] Are database queries cached with a short TTL?

## Docker and operations

-   [ ] Does one Compose project start all required services?
-   [ ] Are required Dockerfiles provided?
-   [ ] Are named volumes configured?
-   [ ] Are Kafka and PostgreSQL health checks configured?
-   [ ] Are secrets excluded from Git?
-   [ ] Does the project recover after restart?

## Airflow enhancement

-   [ ] Does the daily DAG perform freshness check?
-   [ ] Does Spark batch process yesterday's Silver data?
-   [ ] Is Gold written to Parquet and PostgreSQL?
-   [ ] Are at least three SQL quality checks implemented?
-   [ ] Is at least one task configured with retries?
-   [ ] Is Gold displayed in History?

## Submission

-   [ ] Is the NiFi flow JSON committed?
-   [ ] Is the architecture diagram committed?
-   [ ] Are all required screenshots genuine and readable?
-   [ ] Does README explain setup, ports, message key, retention, and
    deduplication?
-   [ ] Is `.env` excluded?
-   [ ] Is `.env.example` included?
-   [ ] Is the GitHub repository public?
-   [ ] Is the LinkedIn post prepared and does it mention DEPI and
    instructor Mohamed Abdullah?

------------------------------------------------------------------------

# 17. First action for the implementation agent

**Do not start by generating every file.**

Start with Phase 0: 1. Inspect the existing repository and working tree.
2. Inspect Docker and available machine resources. 3. Confirm the exact
component versions and compatibility. 4. Present a concise audit:
current state, risks, and proposed file changes. 5. Implement only the
Phase 0 artifacts. 6. Verify Phase 0. 7. Proceed to Phase 1 only after
Phase 0 is verified.

Continue phase by phase. At every stage, implement, run, inspect logs,
test, document, and report. If a requirement cannot be completed, state
exactly why and propose the smallest safe correction. Never conceal
missing functionality behind mock data or claims of completion.

**Success means a reproducible, observable, restart-safe end-to-end
pipeline---not merely a collection of running containers.**
