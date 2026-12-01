# Architecture

## 1. End-to-end flow

```mermaid
flowchart LR
    USGS[USGS all_hour GeoJSON feed] -->|poll every 60 s| BRIDGE[Ingestion bridge<br/>Python 3.11]
    BRIDGE -->|one canonical event<br/>HTTP POST| NIFI[NiFi ListenHTTP<br/>enrich + validate]
    NIFI -->|valid, key=event_id| RAW[(quake.raw<br/>3 partitions)]
    NIFI -->|invalid + error_reason| DLQ[(quake.dlq)]
    RAW --> SPARK[Spark Structured Streaming<br/>spark-submit local]
    SPARK --> BRONZE[(Bronze Parquet<br/>event_date=...)]
    SPARK --> SILVER[(Silver Parquet<br/>event_date=...)]
    SPARK -->|foreachBatch upsert| PG[(PostgreSQL<br/>quakewatch_db)]
    SPARK -->|alerts| ALERTS[(quake.alerts)]
    ALERTS --> SPARK
    SPARK -->|alerts upsert| PG
    PG --> DASH[Streamlit dashboard<br/>PostgreSQL only]
    AIRFLOW[Airflow daily DAG] -->|previous UTC day Silver| BATCH[Spark batch]
    BATCH --> GOLD[(Gold Parquet)]
    BATCH -->|upsert daily_gold| PG
```

## 2. Runtime services (Compose)

| Service | Image | Purpose | Host port |
|---------|-------|---------|-----------|
| `kafka` | `apache/kafka:4.3.1` | KRaft broker | 9092 |
| `kafka-init` | `apache/kafka:4.3.1` | idempotent topic creation, exits | — |
| `postgres` | `postgres:17.12` | serving DB + Airflow metadata DB | 5432 |
| `nifi` | `apache/nifi:2.12.0` | ingestion/validation/routing | 8443, 8082 |
| `ingestion` | local build | USGS poller + normalizer | — |
| `spark-streaming` | local build | structured streaming job | 4040 |
| `dashboard` | local build | Streamlit | 8501 |
| `kafka-ui` | `provectuslabs/kafka-ui:v0.7.2` | optional (profile `tools`) | 8081 |
| `airflow-*` | `apache/airflow:3.4.0` | optional (profile `airflow`) | 8080 |

## 3. Storage

| Named volume | Mount | Contents |
|--------------|-------|----------|
| `kafka_data` | `/var/lib/kafka/data` | Kafka log segments |
| `postgres_data` | `/var/lib/postgresql/data` | databases |
| `nifi_conf` | `/opt/nifi/nifi-current/conf` | NiFi config/state |
| `nifi_flow` | `/opt/nifi/nifi-current/flowfile_repository` | flowfiles |
| `nifi_content` | `/opt/nifi/nifi-current/content_repository` | content |
| `nifi_provenance` | `/opt/nifi/nifi-current/provenance_repository` | provenance |
| `nifi_db` | `/opt/nifi/nifi-current/state` | local state |
| `spark_checkpoints` | `/checkpoints` | per-query checkpoints |
| `data_lake` | `/data_lake` | Bronze/Silver/Gold Parquet |
| `airflow_logs` | `/opt/airflow/logs` | DAG logs (profile) |

## 4. Trust boundaries

- `.env` is local only; `.env.example` is committed with placeholders.
- The dashboard has read-only SQL access patterns (parameterized queries).
- The ingestion bridge is the only component that calls the external USGS API.
- NiFi is the only component that publishes to `quake.raw`/`quake.dlq`.
- Spark is the only writer of Bronze/Silver/aggregates/alerts.
- Airflow is the only writer of Gold.

## 5. Failure paths

| Failure | Behavior |
|---------|----------|
| USGS timeout / non-2xx | bounded retries + backoff, logged, no empty-success masquerade |
| Invalid event | NiFi routes to `quake.dlq` with `error_reason`; raw untouched |
| Kafka down | NiFi retry/failure queues; bridge retries POST |
| PostgreSQL down | Spark batch retried on next micro-batch; idempotent upserts |
| Spark restart | resumes from checkpoints; no duplicate PK rows |
| Dashboard DB down | explicit outage message, no fake values |
| Airflow partition missing | task fails with a clear message |

Diagrams (`architecture.png`, `data_flow.png`, `database_schema.png`) are
generated in Phase 7 from this document and the SQL schema.
