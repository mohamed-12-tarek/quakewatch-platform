<div align="center">
  <h1>QuakeWatch Platform</h1>
  <p><strong>Real-Time Seismic Intelligence & Geospatial Streaming Pipeline</strong></p>
</div>
<p align="center">
  <img width="2560" height="1280" alt="cover" src="https://github.com/user-attachments/assets/c2f4a68d-83bd-4943-9eff-aaed372b1a5a" />
</p>

<p align="center">
  <img alt="Docker Compose" src="https://img.shields.io/badge/Docker_Compose-v2+-1b3a4b?style=flat-square&logo=docker&logoColor=white">
  <img alt="Apache NiFi" src="https://img.shields.io/badge/Apache_NiFi-2.12.0-1b3a4b?style=flat-square&logo=apachenifi&logoColor=white">
  <img alt="Apache Kafka" src="https://img.shields.io/badge/Apache_Kafka-4.3.1-1b3a4b?style=flat-square&logo=apachekafka&logoColor=white">
  <img alt="Apache Spark" src="https://img.shields.io/badge/Apache_Spark-4.3.0-1b3a4b?style=flat-square&logo=apachespark&logoColor=white">
  <img alt="PostgreSQL" src="https://img.shields.io/badge/PostgreSQL-17.12-1b3a4b?style=flat-square&logo=postgresql&logoColor=white">
  <img alt="Python" src="https://img.shields.io/badge/Python-3.11-1b3a4b?style=flat-square&logo=python&logoColor=white">
</p>

<p align="center">
  <a href="#overview">Overview</a> &nbsp;|&nbsp;
  <a href="#architecture">Architecture</a> &nbsp;|&nbsp;
  <a href="#quick-start">Quick start</a> &nbsp;|&nbsp;
  <a href="#data-contract">Data contract</a> &nbsp;|&nbsp;
  <a href="#configuration">Configuration</a> &nbsp;|&nbsp;
  <a href="#project-status">Status</a>
</p>

---

## Overview

QuakeWatch is an end-to-end streaming data platform for global seismic activity. It polls the public USGS earthquake feed, validates each event in Apache NiFi, transports it through Kafka, and processes it with Spark Structured Streaming. Results are stored as Parquet (Bronze, Silver, Gold) and in PostgreSQL, and are presented in a Streamlit dashboard. Apache Airflow runs the daily Gold-layer batch analytics.

**What the platform provides**

- **Validated ingestion.** Every event passes schema validation in NiFi. Invalid events are routed to a dead-letter topic with a reason instead of being dropped.
- **Streaming processing.** Spark handles deduplication, enrichment, sliding-window aggregation and grid-based geospatial grouping.
- **Anomaly detection and alerting.** Rule-based alerts for strong and major events, and a z-score rule for regional activity spikes.
- **Layered data lake.** Raw (Bronze), cleaned and deduplicated (Silver), and daily aggregated (Gold) Parquet datasets.
- **Live dashboard.** A Streamlit app reads from PostgreSQL only, so the UI stays decoupled from the streaming layer.
- **Reproducible deployment.** One `docker compose up` brings up the full stack with health checks and persistent volumes.

> **Observational analytics only.** QuakeWatch reports and analyzes events published by USGS. It does not predict earthquakes and is not a substitute for official emergency services or hazard assessments.

## Architecture

<p align="center">
  <img width="1000" height="563" alt="architecture-animated" src="https://github.com/user-attachments/assets/a42b4584-8c21-47de-bef2-f772c23fc5d9" />
</p>

```mermaid
flowchart TD
    A[USGS API] -->|poll every 60 s| B[Python ingestion bridge]
    B -->|one canonical event| C[NiFi ListenHTTP]
    C -->|valid| D[(Kafka: quake.raw)]
    C -->|invalid| E[(Kafka: quake.dlq)]
    D --> F[Spark Structured Streaming]
    F --> G[Bronze Parquet]
    F --> H[Silver Parquet, deduplicated]
    F --> I[(PostgreSQL: events, aggregates, alerts)]
    F --> J[(Kafka: quake.alerts)]
    I --> K[Streamlit dashboard]
    L[Airflow, daily] --> M[Freshness check]
    M --> N[Spark batch on Silver]
    N --> O[Gold Parquet and PostgreSQL daily_gold]
    O --> P[SQL quality checks]
```

The dashboard reads from PostgreSQL only. It never queries Kafka or Spark directly. A longer description is in [`docs/architecture/architecture.md`](docs/architecture/architecture.md).

### Data layers

| Layer  | Format and location                     | Purpose                                         |
| ------ | --------------------------------------- | ----------------------------------------------- |
| Bronze | Parquet, partitioned by `event_date`    | Events exactly as validated, kept for replay    |
| Silver | Parquet                                 | Deduplicated, typed and enriched events         |
| Gold   | Parquet and PostgreSQL `daily_gold`     | Daily aggregates produced by the Airflow batch  |

### Kafka topics

| Topic         | Key        | Content                                          |
| ------------- | ---------- | ------------------------------------------------ |
| `quake.raw`   | `event_id` | Valid canonical events                           |
| `quake.dlq`   | none       | Invalid events with an `error_reason`            |
| `quake.alerts`| none       | Alerts raised by the Spark streaming job         |

### Alert rules

| Rule            | Condition                              | Setting                  |
| --------------- | -------------------------------------- | ------------------------ |
| Strong event    | magnitude at or above threshold        | `STRONG_EVENT_MAGNITUDE` |
| Major event     | magnitude at or above threshold        | `MAJOR_EVENT_MAGNITUDE`  |
| Regional spike  | z-score above threshold vs. baseline   | `ANOMALY_Z_THRESHOLD`    |
| Hotspot         | events per 5-min cell window at or above threshold | `HOTSPOT_MIN_EVENTS` |

These are analytical rules defined by this project, not official classifications.

## Technology stack

| Layer          | Technology                                                     |
| -------------- | -------------------------------------------------------------- |
| Source         | USGS `all_hour.geojson`                                        |
| Ingestion      | Python 3.11 bridge, Apache NiFi 2.12.0                         |
| Event backbone | Apache Kafka 4.3.1 (KRaft, no ZooKeeper)                       |
| Processing     | Apache Spark 4.3.0 (Scala 2.13, Java 17), Structured Streaming |
| Data lake      | Parquet in Bronze, Silver and Gold layers                      |
| Serving        | PostgreSQL 17.12                                               |
| Dashboard      | Streamlit                                                      |
| Orchestration  | Apache Airflow 3.4.0                                           |
| Deployment     | Docker Compose with named volumes and health checks            |

Pinned versions and compatibility notes: [`docs/design/versions.md`](docs/design/versions.md).

## Quick start

**Requirements:** Docker Desktop with at least 4 GB of memory allocated to the engine, Docker Compose v2 or later, and about 8 GB of free disk space.

```bash
git clone https://github.com/mohamed-12-tarek/quakewatch-platform.git
cd quakewatch-platform

cp .env.example .env        # Windows: copy .env.example .env
# Open .env and replace every change_me value

docker compose up -d --build
```

`.env` is ignored by Git. `.env.example` only contains safe placeholders.

The one-shot `nifi-flow-deploy` job creates the `QuakeWatch_Ingestion` flow in NiFi on first start and skips it afterwards. To redeploy or re-export `config/nifi/flow.json`: `docker compose run --rm nifi-flow-deploy`.

Once the stack is healthy (`bash scripts/health_check.sh`), open the dashboard at <http://localhost:8501>. Step-by-step verification and the evidence checklist are in [`docs/RUNBOOK.md`](docs/RUNBOOK.md).

### Services and ports

| Service                     | Address                       |
| --------------------------- | ----------------------------- |
| Streamlit dashboard         | <http://localhost:8501>       |
| NiFi                        | <https://localhost:8443/nifi> |
| Kafka UI (profile `tools`)  | <http://localhost:8081>       |
| Airflow (profile `airflow`) | <http://localhost:8080>       |
| Spark UI (while streaming)  | <http://localhost:4040>       |
| PostgreSQL                  | `localhost:5433` (`POSTGRES_HOST_PORT`, optional) |
| Kafka (inside Docker)       | `kafka:9092`                  |
| Kafka (host tools)          | `localhost:29092` (`KAFKA_HOST_PORT`) |

Airflow and Kafka UI are optional Compose profiles, so they can stay off on machines with limited memory:

```bash
docker compose --profile tools --profile airflow up -d
```

<details>
<summary><strong>Operational commands</strong></summary>

<br>

```bash
docker compose ps
docker compose logs -f kafka
docker compose logs -f nifi
docker compose logs -f spark-streaming
docker compose logs -f dashboard
docker compose restart spark-streaming
docker compose down             # stops services, keeps named volumes
```

`docker compose down -v` deletes all stored data and Spark checkpoints. Only run it when you want a clean slate.

</details>

## Data contract

The canonical event schema, the dead-letter envelope, Kafka keys, PostgreSQL tables and derived columns are defined in [`docs/design/data_dictionary.md`](docs/design/data_dictionary.md). The rules that matter most:

- GeoJSON coordinate order is `[longitude, latitude, depth_km]`. It is never reversed.
- All timestamps are UTC. Source epoch milliseconds are converted once, at ingestion.
- `quake.raw` is keyed by `event_id`.
- Invalid events go to `quake.dlq` with an `error_reason`. Nothing is dropped silently.

## Reliability

| Concern           | Approach                                                                                   |
| ----------------- | ------------------------------------------------------------------------------------------ |
| Deduplication     | `withWatermark(event_ts, 2h)` + `dropDuplicatesWithinWatermark(event_id)`: first copy wins, state expires with the watermark, re-sent copies older than the watermark are dropped as late data |
| Idempotent writes | PostgreSQL uses deterministic primary keys and `INSERT ... ON CONFLICT` upserts            |
| Checkpoints       | Each streaming query has its own checkpoint under `/checkpoints/{bronze,silver,serving,aggregates,regional_statistics,alerts,dlq}` |
| Restarts          | Spark resumes from its checkpoints and does not create duplicate keys                      |

Writes to multiple sinks are not a single global exactly-once transaction. Reprocessing is safe because every sink is idempotent.

## Configuration

All settings are environment variables defined in `.env`.

| Variable                           | Default                  | Description                                  |
| ---------------------------------- | ------------------------ | -------------------------------------------- |
| `USGS_API_URL`                     | `all_hour` feed          | Source endpoint                              |
| `POLL_INTERVAL_SECONDS`            | `60`                     | How often the feed is polled                 |
| `GRID_PRECISION`                   | `1`                      | Decimal places for grid cells (about 111 km) |
| `DEDUP_WATERMARK`                  | `2 hours`                | Event-time deduplication boundary            |
| `WINDOW_DURATION` / `WINDOW_SLIDE` | `5 minutes` / `1 minute` | Aggregation window                           |
| `STRONG_EVENT_MAGNITUDE`           | `4.5`                    | Threshold for the strong-event rule          |
| `MAJOR_EVENT_MAGNITUDE`            | `6.0`                    | Threshold for the major-event rule           |
| `ANOMALY_Z_THRESHOLD`              | `3.0`                    | Z-score threshold for the regional spike rule |

## Repository layout

```text
docker-compose.yaml   Services, network, volumes and health checks
ingestion/            USGS poller and event normalizer
config/               Kafka topics, NiFi flow export, Spark defaults
spark/                Streaming and batch jobs, schemas, transformations
database/             Ordered SQL init scripts and analytical queries
dashboard/            Streamlit app, pages, components, DB service layer
airflow/              Daily analytics and health DAGs
scripts/              Topic and DB init, health checks, smoke tests
tests/                Unit tests, integration tests, fixtures
docs/                 Roadmap, architecture, design notes, data dictionary
```

## Testing

```bash
pip install -e '.[dev,spark]' -r dashboard/requirements.txt
pytest tests/unit            # fast: contracts, wiring, Compose/env checks
pytest tests/spark           # local Spark 4.3.0 (needs Java 17+, ~1-2 min)
pytest tests/integration     # needs a throwaway PostgreSQL (see below)
ruff check .
```

Integration tests TRUNCATE the serving tables, so point them at a disposable database. They default to `localhost:5432`, db `quakewatch_db`, user `quakewatch`, password `testpw` (override with `POSTGRES_*`) and skip when nothing is reachable. Example: `docker run -d -p 5432:5432 -e POSTGRES_USER=quakewatch -e POSTGRES_PASSWORD=testpw -e POSTGRES_DB=quakewatch_db postgres:17.12`.

Tests that need the full running stack (Kafka, NiFi, restart behaviour) are in [`docs/RUNBOOK.md`](docs/RUNBOOK.md) and `scripts/smoke_test.sh`.

## Documentation

| Document                                                        | Description                          |
| --------------------------------------------------------------- | ------------------------------------ |
| [Runbook](docs/RUNBOOK.md)                                      | Verify each phase, collect evidence  |
| [Roadmap](docs/ROADMAP.md)                                      | Phase plan, acceptance criteria      |
| [Architecture](docs/architecture/architecture.md)               | Components and data flow             |
| [Design decisions](docs/design/design_decisions.md)             | Why the stack looks the way it does  |
| [Version matrix](docs/design/versions.md)                       | Pinned versions and compatibility    |
| [Data dictionary](docs/design/data_dictionary.md)               | Schemas, tables, derived columns     |
| [Project blueprint](docs/design/project_blueprint.md)           | Original project plan                |

## Project status

QuakeWatch is under active development and is built in phases. Acceptance criteria and evidence for each phase are tracked in [`docs/ROADMAP.md`](docs/ROADMAP.md). Features described above are the design targets for the phases that are not yet complete.

Code exists for phases 1-6, but **a phase is only marked verified after it has been run end to end with evidence**. Unit and local-Spark tests pass (see Testing); the Docker stack has not yet been run against this revision.

| Phase | Scope                              | Status |
| ----- | ---------------------------------- | ------ |
| 0     | Repository and environment audit   | Done |
| 1     | Infrastructure foundation          | Code written, not run |
| 2     | USGS ingestion through NiFi        | Code written, not run |
| 3     | Spark streaming core               | Code written, logic tested locally, not run in Docker |
| 4     | Advanced intelligence              | Code written, pure rules unit-tested |
| 5     | Streamlit dashboard                | Code written, not run |
| 6     | Airflow daily batch                | Code written, date logic tested, not run |
| 7     | Operational hardening and delivery | Open: screenshots, flow export, LinkedIn post |

## Limitations

- Local-first setup: a single Kafka broker and a single Spark runtime. This is not a high-availability deployment.
- The grid is a rounded latitude/longitude grouping. It is not equal-area and does not follow fault-zone geometry.
- Alert thresholds are analytical rules defined by this project, not official classifications.
- Historical anomaly baselines need time to build up. No synthetic history is used.
- The baseline only contains windows that had at least one event (empty windows are not stored), so it describes activity *when* a cell is active. Cells with constant counts have zero variance and get no z-score; the absolute hotspot rule is the fallback there.
- Deduplication keeps the first copy of an event: later USGS revisions (magnitude, review status) are not applied.
- Freshness (dashboard, Airflow) is measured on event time. Quiet spells with no new earthquake can look stale even when the pipeline is healthy.

## Data source

Earthquake data comes from the [USGS Earthquake Hazards Program](https://earthquake.usgs.gov/earthquakes/feed/) real-time GeoJSON feeds. USGS data is in the public domain.

---

<p align="center">
  Maintained by <a href="https://github.com/mohamed-12-tarek">@mohamed-12-tarek</a>
</p>
