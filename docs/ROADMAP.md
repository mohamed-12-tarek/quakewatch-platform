# QuakeWatch — Phased Delivery Plan

This is the execution roadmap for the project. It mirrors Section 13 of the
blueprint and is the single place where phase status is tracked.

**Rule:** a phase is marked `DONE` only when its code/config exists, its
documented commands were executed, its acceptance checks passed, evidence was
captured, and no critical `TODO` remains. A phase with unverified items is
marked `IN PROGRESS` or `BLOCKED` with the exact blocker.

## Status summary

| Phase | Name | Status | Evidence |
|-------|------|--------|----------|
| 0 | Repository and environment audit | DONE | `docs/design/versions.md`, `docs/design/design_decisions.md` |
| 1 | Infrastructure foundation | CODE WRITTEN, NOT RUN | see audit below |
| 2 | USGS ingestion through NiFi | CODE WRITTEN, NOT RUN | see audit below |
| 3 | Spark streaming core | CODE WRITTEN, NOT RUN | see audit below |
| 4 | Advanced intelligence | CODE WRITTEN, NOT RUN | see audit below |
| 5 | Streamlit dashboard | CODE WRITTEN, NOT RUN | see audit below |
| 6 | Airflow daily batch | CODE WRITTEN, NOT RUN | see audit below |
| 7 | Operational hardening and delivery | TODO | — |

### Audit 2026-11-29 (code review + local Spark 4.3.0 / pytest; Docker was not available)

Fixed, each with a regression test that fails on the old code:

| Finding | Evidence |
|---------|----------|
| `dlq_writer` handler signature made every micro-batch raise `TypeError`, which would crash the whole app via `awaitAnyTermination()` | `tests/unit/test_wiring.py` |
| `from_json` on Spark 4.3 returns an all-null struct (not NULL) for malformed JSON, so it reached the DLQ with the wrong reason and no payload | `tests/spark` (`try_parse_json`) |
| `withWatermark + dropDuplicates(event_id)` never evicted state (rows 2,3,4,5,6 while the watermark advanced); now `dropDuplicatesWithinWatermark` | `tests/spark` |
| DLQ ids used `current_timestamp()`, so replays created duplicate rows; now derived from the Kafka record | `tests/spark` |
| Default `KAFKA_CLUSTER_ID` decoded to 18 bytes (KRaft needs 16): broker would not start | `tests/unit/test_wiring.py` |
| Spark image lacked `/checkpoints` and `/data_lake` owned by `spark` (named volumes would be root-owned) and `TZ=UTC` | `tests/unit/test_wiring.py` |
| Kafka host port 9092 mapped to advertised 29092 | `tests/unit/test_wiring.py` |
| Airflow `{{ ds }}` is *today* on Airflow 3 cron-trigger runs; batch date now "fire time minus one day", and the quality checks use the same date | `tests/unit/test_airflow_dates.py` |
| **All four PostgreSQL upserts failed** (`INSERT has more target columns than expressions`: `processed_at`/`updated_at`/`created_at`/`recorded_at` listed without values), so Spark could never have filled the serving layer | `tests/integration/test_postgres_writes.py` (real PostgreSQL) |
| Historical Analytics queried a non-existent `earthquake_events.grid_cell` | `tests/integration/test_dashboard_pages.py` (all 5 pages, empty/seeded/outage) |
| NiFi flow was never deployed by Compose; added `nifi-flow-deploy` (`--if-missing`) | not run |

Verified without Docker against a local PostgreSQL 16: schema init (idempotent), upserts and replay, anomaly warm-up/spike/zero-variance, Airflow freshness and quality SQL, all five Streamlit pages (empty, seeded, DB down).

Still unverified (needs Docker): every item below marked `[ ]`, plus Airflow 3.4 specifics (admin user creation, health URL, `docker.sock` permission for `DockerOperator`).

---

## Phase 0 — Repository and environment audit

**Goal:** a clean, understood starting point with verified tooling and pinned
versions.

Tasks:

- [x] Inspect working directory and Git state (directory was empty; repo initialized).
- [x] Record OS, Docker, Compose, CPU, RAM, free disk, port availability.
- [x] Create `.gitignore`, `.env.example`, `pyproject.toml`, repository skeleton.
- [x] Verify image tags on Docker Hub (Kafka 4.3.1, NiFi 2.12.0, Spark 4.3.0, PostgreSQL 17.12).
- [x] Verify the Spark Kafka connector coordinate in Maven Central.
- [x] Record the version matrix and design decisions.
- [x] Document architecture, data contract, and data dictionary.

Acceptance:

- [x] Repository is understandable and contains no secrets.
- [x] Docker daemon is accessible (`29.8.2`, Linux engine, 4.0 GB RAM, 8 CPUs).
- [x] Versions are pinned or explicitly marked pending verification.
- [x] No unrelated work was overwritten (directory was empty).

Known limitation: the host has 7.8 GB RAM (≈1.5 GB free before containers).
The profile is tuned for this; see `docs/design/design_decisions.md`.

## Phase 1 — Infrastructure foundation

Tasks:

- [ ] Docker Compose: Kafka KRaft, PostgreSQL, NiFi, topic-init.
- [ ] Internal network + named persistent volumes.
- [ ] Kafka and PostgreSQL health checks; startup ordering.
- [ ] Explicit topic creation (`quake.raw`, `quake.dlq`, `quake.alerts`).
- [ ] Verify partitions, retention, and cross-container DNS.
- [ ] PostgreSQL schema initialization (all tables + indexes + constraints).

Acceptance:

- [ ] Kafka and PostgreSQL healthy; NiFi UI reachable.
- [ ] All topics exist with intended partition counts and retention.
- [ ] Data survives `docker compose restart`.
- [ ] `.env` is not tracked by Git.

## Phase 2 — USGS ingestion through NiFi

Tasks:

- [ ] Poll USGS at most every 60 s with timeout/retry/backoff and failure logging.
- [ ] Deliver one source event per request to NiFi `ListenHTTP`.
- [ ] NiFi normalizes/enriches (`source`, `ingest_time`), validates, routes.
- [ ] Valid → `quake.raw` (key = `event_id`), invalid → `quake.dlq` with reason.
- [ ] Back pressure, retry/failure relationships, no silent drops.
- [ ] Export and commit NiFi flow JSON; capture provenance evidence.

Acceptance:

- [ ] Individual canonical events appear in `quake.raw`.
- [ ] A deliberately invalid event reaches `quake.dlq` with `error_reason`.
- [ ] Data Provenance traces an event end to end.
- [ ] Flow JSON is committed and importable.

## Phase 3 — Spark streaming core

Tasks:

- [ ] Spark image with the exact connector JAR baked in.
- [ ] Explicit `StructType`; `from_json`; typed/cleaned columns.
- [ ] Coordinate/required-field validation.
- [ ] Derived `event_date`, `event_hour`, `grid_cell`.
- [ ] Watermark + dedup by `event_id`.
- [ ] Event-time 5-minute / 1-minute-slide aggregation.
- [ ] Bronze + Silver Parquet with date partitions.
- [ ] Separate checkpoints per query.
- [ ] `foreachBatch` upserts into PostgreSQL.
- [ ] Alert rules → `quake.alerts` + PostgreSQL.
- [ ] Restart test: no duplicate rows.

Acceptance:

- [ ] Runs via `spark-submit` in a container, no schema inference.
- [ ] Bronze/Silver files exist; aggregates and alerts in PostgreSQL.
- [ ] Each query has its own checkpoint; restart creates no duplicates.

## Phase 4 — Advanced intelligence

Tasks:

- [ ] Finalize grid precision and document cell size.
- [ ] Regional activity windows and hotspot criteria.
- [ ] Historical baseline per grid cell.
- [ ] Anomaly z-score with warm-up and zero-variance safeguards.
- [ ] Deterministic alert IDs; persist `regional_statistics`.
- [ ] Unit tests with deterministic fixtures.

Acceptance:

- [ ] Hotspot results reproducible; anomaly exposes baseline samples + score.
- [ ] No anomaly without a usable baseline.
- [ ] Alert IDs stable on reprocessing.

## Phase 5 — Streamlit dashboard

Tasks:

- [ ] PostgreSQL-only service layer with pooling, parameterized SQL, timeouts.
- [ ] Dark theme; 5 pages.
- [ ] ≥4 KPIs, ≥2 live charts, latest alerts/events, freshness timestamp.
- [ ] ≥2 filters; auto-refresh ≤10 s; short-TTL cache.
- [ ] Empty-state and outage handling.

Acceptance:

- [ ] Opens on `http://localhost:8501`; reads PostgreSQL only.
- [ ] Live refresh works; history charts and filters work; no fake metrics.

## Phase 6 — Airflow daily batch

Tasks:

- [ ] Airflow service/profile and metadata DB.
- [ ] `quakewatch_daily_analytics` DAG, `@daily`, `catchup=False`.
- [ ] Freshness check (fail if newest event older than 10 minutes).
- [ ] Spark batch on previous UTC day's Silver partition.
- [ ] Gold Parquet + idempotent `daily_gold` upsert.
- [ ] ≥3 SQL quality checks; retries configured.
- [ ] Gold visible in Historical Analytics.

Acceptance:

- [ ] DAG visible and successful; rerun does not duplicate Gold rows.
- [ ] Quality checks pass on valid data; Gold appears in the dashboard.

## Phase 7 — Operational hardening and delivery

Tasks:

- [ ] Kafka UI; full health checks; cold start with `docker compose up -d --build`.
- [ ] Restart, failure, and replay tests.
- [ ] Required screenshots; architecture/data-flow/schema diagrams.
- [ ] Final README, security review, LinkedIn post.

Acceptance:

- [ ] One documented command starts the project.
- [ ] Data persists; required genuine evidence exists; README supports clean setup.
