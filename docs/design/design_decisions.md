# Design Decisions

Each decision records the context, the choice, and the consequence. Update this
file whenever an implementation choice changes.

---

## D-001 — Ingestion topology: Python bridge → NiFi ListenHTTP

**Context.** The blueprint allows either (a) NiFi polling USGS directly or (b) a
small Python bridge that polls and POSTs events to NiFi `ListenHTTP`. The DEPI
requirements demand NiFi ingestion/validation and a poll interval of at most
60 seconds.

**Decision.** Use the **bridge pattern**:

```text
USGS API → ingestion bridge (poll 60 s, normalize, unit-tested)
         → HTTP POST one canonical event per request
         → NiFi ListenHTTP → enrich/validate → quake.raw | quake.dlq
```

The bridge performs GeoJSON → canonical normalization (including the
`[longitude, latitude, depth]` order and epoch-ms → ISO-8601 UTC conversion)
because that logic is deterministic and easy to unit-test in Python. NiFi owns
the ingestion gateway responsibilities: receipt, enrichment (`source`,
`ingest_time`), schema validation, valid/DLQ routing, retry/failure
relationships, and Kafka publication.

**Why not direct NiFi polling?** Nested GeoJSON extraction plus epoch
conversion inside NiFi would require custom scripting/record processing, which
is harder to verify and to reproduce from an exported flow JSON. The bridge is
an explicitly sanctioned alternative, not a second simultaneous source path.

**Consequence.** The pipeline has one extra lightweight container. The bridge
must be robust (timeouts, retries, graceful shutdown) and must never silently
drop events. This choice is documented in the README and is visible in the
architecture diagram.

---

## D-002 — Spark topology: single runtime container

**Context.** A Spark master/worker cluster adds containers and memory pressure
on an 8 GB host.

**Decision.** One `spark-streaming` container runs the job with
`spark-submit --master local[*]` (driver and executor in the same JVM). Memory
is capped (`SPARK_DRIVER_MEMORY` / `SPARK_EXECUTOR_MEMORY`, default 768 MB).

**Consequence.** The Spark UI is available from the driver on port 4040 while
the job runs. This is sufficient for the assignment's Structured Streaming
evidence; a real cluster is out of scope.

---

## D-003 — Kafka in KRaft mode, explicit topics

**Decision.** Single-broker KRaft (`apache/kafka:4.3.1`), `PLAINTEXT` internal
listener on `kafka:9092`, no ZooKeeper, no broker auto-creation. Topics are
created by an idempotent init service:

| Topic | Partitions | Retention |
|-------|-----------|-----------|
| `quake.raw` | 3 | 3 days |
| `quake.dlq` | 1 | 7 days |
| `quake.alerts` | 3 | 7 days |

Raw messages are keyed by `event_id`; alert messages by a deterministic alert
key. Keys provide partition routing and debugging identity; they do **not**
replace Spark watermark deduplication.

**Consequence.** The topic-init service waits for broker readiness and exits
non-zero if creation/verification fails. Retention is a project choice and is
documented as a disk trade-off.

---

## D-004 — Storage layout and partitioning

**Decision.** Parquet lake mounted on a named volume:

```text
/data_lake/bronze/event_date=YYYY-MM-DD/
/data_lake/silver/event_date=YYYY-MM-DD/
/data_lake/gold/event_date=YYYY-MM-DD/
```

Partition by `event_date` only. Checkpoints live on a separate named volume
(`/checkpoints/{bronze,silver,serving,alerts}`), one per streaming query.

**Consequence.** No high-cardinality `event_id` partitioning. Small-file
compaction is an optional post-core enhancement.

---

## D-005 — PostgreSQL is the only serving store

**Decision.** Dedicated database `quakewatch_db`, initialized by ordered SQL
scripts in `database/init/`. Streamlit reads PostgreSQL only; it never imports
Kafka/Spark clients or reads Parquet/CSV. Airflow writes Gold to PostgreSQL and
Parquet. Airflow's metadata lives in a separate `airflow_db` on the same
PostgreSQL server to avoid another container on the 8 GB host.

**Consequence.** Dashboard queries are parameterized and cached with a short
TTL. Empty tables and outages render explicit empty/`N/A` states.

---

## D-006 — Idempotency and sink semantics

**Decision.** Deterministic primary keys, `INSERT ... ON CONFLICT` upserts,
per-query persistent checkpoints, and per-micro-batch transactions.

- Event alerts: `alert_id = sha256(alert_type + ':' + event_id)[:32]`.
- Window alerts: `alert_id = sha256(alert_type + ':' + grid_cell + ':' + window_start)[:32]`.
- Event upsert policy: update only when the incoming source observation is not
  older than the stored one; `processed_at` is refreshed on write.

**Consequence.** Reprocessing is safe but not globally atomic across Kafka,
Parquet, and PostgreSQL. The README states this explicitly; no exactly-once
claim is made.

---

## D-007 — Geographic grid

**Decision.** `grid_cell = f"{round(lat, 1)}_{round(lon, 1)}"` with precision 1
by default (`GRID_PRECISION`), shared by streaming and batch jobs.

**Consequence.** Cells are roughly 111 km tall and ~96 km wide at 30° latitude;
they are a simple spatial grouping, not equal-area geometry and not a geological
fault-zone model. The dashboard explains this limitation.

---

## D-008 — Alert thresholds and anomaly logic

**Decision.** Configurable analytical rules, not hazard classifications:

- `STRONG_EARTHQUAKE`: magnitude ≥ 4.5
- `MAJOR_EARTHQUAKE`: magnitude ≥ 6.0
- `REGIONAL_ACTIVITY_SPIKE`: z-score ≥ 3.0 with ≥ 5 baseline samples
- `SEISMIC_HOTSPOT`: configurable count threshold in a 5-minute window

Anomaly z-score = `(current_count - baseline_mean) / baseline_stddev`. No score
is emitted when the baseline is insufficient or the standard deviation is zero;
the UI shows "baseline warming up" instead. Activity spikes are never described
as predictions.

**Consequence.** Thresholds may be calibrated after observing real feed volume;
the UI displays the window and criteria used.

---

## D-009 — Time handling

**Decision.** Store and transport UTC everywhere. Convert source epoch
milliseconds to ISO-8601 UTC exactly once (bridge). PostgreSQL uses
`TIMESTAMPTZ`. Window aggregation uses event time, not ingest time.

**Consequence.** Timestamp precision is milliseconds at the source; ISO strings
carry second precision after conversion. This is documented in the data
dictionary.

---

## D-010 — Configuration and secrets

**Decision.** All tunables and credentials come from `.env` (ignored by Git);
`.env.example` contains placeholders only. Images are pinned; no secrets in
Dockerfiles, Compose defaults, screenshots, or Git history.

**Consequence.** A fresh clone requires `copy .env.example .env` plus password
replacement before `docker compose up`.

---

## D-011 — Phase gating

**Decision.** Implement in the order defined in `docs/ROADMAP.md`. A phase is
only `DONE` after its commands were executed and its acceptance checks passed.
No mock data or hard-coded metrics are allowed in a completed phase.

**Consequence.** Progress is slower but every reported result is reproducible.

## DD-A1 Watermark deduplication (2026-11-29)

`withWatermark(event_ts) + dropDuplicates(["event_id"])` keeps every key forever because the watermark column is not in the key (measured on Spark 4.3.0). We use `dropDuplicatesWithinWatermark(["event_id"])`: keyed on `event_id` only, state expires with the watermark. A copy re-sent after expiry is older than the watermark and is dropped as late data (tested for 10 minute and 2 hour delays), so it is never emitted twice. Consequence: first-seen wins; USGS revisions are not applied.

## DD-A2 Malformed JSON detection

`from_json` is not used to detect bad JSON (all-null struct on Spark 4.x). `try_parse_json` decides; malformed rows go to the DLQ verbatim with `invalid_json`.

## DD-A3 DLQ identity

`dlq_id = sha256(topic:partition:offset:kafka_timestamp:error_reason)[:32]`. One Kafka record yields at most one DLQ row per reason, regardless of replays.

## DD-A4 Airflow batch date

The batch date is `(data_interval_end or logical_date or run_after) - 1 day`, valid for Airflow 2 and 3 and for manual runs. `ds` is not used.

## DD-A5 Anomaly baseline limitation

The baseline is built from stored windows, which exist only for windows with events. Zero-filling was rejected because downtime of the stream is indistinguishable from silence. Hotspot (absolute count) is the fallback for zero-variance cells.

