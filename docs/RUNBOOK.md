# QuakeWatch runbook: verify each phase and collect evidence

Run from the repository root. Nothing here deletes data. **Do not** run `docker compose down -v` unless you want a clean slate.
Capture screenshots full screen with taskbar and clock visible (DEPI requirement). Save them in `docs/screenshots/`.

## 0. Before starting
```bash
cp .env.example .env          # Windows: copy .env.example .env
# set POSTGRES_PASSWORD, NIFI_SINGLE_USER_PASSWORD (>= 12 chars), AIRFLOW_FERNET_KEY
pip install -e '.[dev,spark]' && pytest tests/unit      # should pass before you start Docker
docker compose config -q                                  # validates the Compose file
```

## 1. Infrastructure (Phase 1)
```bash
docker compose up -d --build kafka kafka-init postgres nifi
docker compose ps -a && bash scripts/health_check.sh
bash scripts/describe_topics.sh
docker compose restart kafka postgres      # data must survive
```
Expect: kafka and postgres `healthy`, `kafka-init` exited 0, topics `quake.raw` (3 partitions), `quake.dlq`, `quake.alerts`.
If Kafka exits immediately: `docker compose logs kafka` (cluster id / listeners).
Screenshots: **3** topic list, **4** `quake.raw` describe, **13** `docker compose ps`.

## 2. Ingestion (Phase 2)
```bash
docker compose up -d nifi-flow-deploy ingestion
docker compose logs nifi-flow-deploy        # "Created process group" or "already exists"
docker compose logs -f ingestion            # "Poll summary: received=.. sent=.."
bash scripts/consume_raw.sh
```
Invalid test: `docker compose run --rm ingestion python -c "import requests;requests.post('http://nifi:8083/dlqListener',json={'payload':{'id':'test_bad'},'error_reason':'manual test','source':'USGS','ingest_time':'2026-11-29T00:00:00Z','event_id':'test_bad'})"` then `bash scripts/consume_dlq.sh`.
Commit the exported flow: `git add config/nifi/flow.json`.
Screenshots: **1** NiFi canvas with queue counts, **2** Data Provenance of one event, **5** raw consumer, **6** DLQ consumer.
If login fails, check which credential variable names your NiFi image honours (`SINGLE_USER_CREDENTIALS_*`).

## 3. Spark (Phase 3/4)
```bash
docker compose up -d --build spark-streaming
docker compose logs -f spark-streaming      # all 7 queries started, no TypeError / PermissionError
docker compose exec spark-streaming ls /data_lake/bronze /data_lake/silver /checkpoints
docker compose exec postgres psql -U quakewatch -d quakewatch_db -c "select count(*) from earthquake_events"
```
Wait ~10 minutes for windows to close, then `select * from earthquake_aggregates order by window_end desc limit 10;` and `select * from earthquake_alerts order by detected_at desc limit 10;`.
Screenshots: **7** Spark UI :4040 Structured Streaming tab, **8** Bronze folders, **9** Silver `event_date=` folders, **10** aggregates query, **11** alerts query.

### Restart-safety test (screenshot 12)
```bash
Q="select (select count(*) from earthquake_events) e,(select count(*) from earthquake_alerts) a,(select count(*) from dlq_events) d"
docker compose exec postgres psql -U quakewatch -d quakewatch_db -c "$Q"
docker compose stop spark-streaming && docker compose start spark-streaming
sleep 120
docker compose exec postgres psql -U quakewatch -d quakewatch_db -c "$Q"
docker compose exec postgres psql -U quakewatch -d quakewatch_db -c "select event_id,count(*) from earthquake_events group by 1 having count(*)>1"
docker compose exec spark-streaming ls /checkpoints
```
Expect: counts only grow, duplicate query returns 0 rows, checkpoints intact.

### Troubleshooting: spark-streaming restarts forever
`docker compose logs spark-streaming` shows `Failed to read log file ... /checkpoints/<query>/offsets/N. Incomplete log file`.
Cause: the container was killed while Spark wrote that file (host sleep, Docker hang). The entrypoint now repairs this
on start (`spark/repair_checkpoints.sh`, rebuild the image once). Without a rebuild, repair the volume by hand:
```powershell
docker compose stop spark-streaming
docker run --rm -v quakewatch_spark_checkpoints:/checkpoints -v "${PWD}/spark/repair_checkpoints.sh:/repair.sh:ro" alpine sh /repair.sh /checkpoints
docker compose start spark-streaming
```
Never delete the whole checkpoint volume to fix this: you would lose the stream position.

### Troubleshooting: a shell script fails inside a container (kafka-init exit 2)
CRLF line endings. `.gitattributes` forces LF; if your working tree already has CRLF run `git add --renormalize .`.

## 4. Dashboard (Phase 5)
Open http://localhost:8501. Check: 4+ KPIs, 2+ charts, alerts table, filters change results, page refreshes within 10 s, sensible message when PostgreSQL is stopped.
Screenshots: **14** Live page, **15** History with a filter applied.

## 5. Airflow (Phase 6)
```bash
docker compose --profile airflow up -d --build airflow
docker compose logs airflow | tail -50      # Airflow 3 prints the generated admin password here
```
Trigger `quakewatch_daily_analytics` from the UI. It needs a Silver partition for the **previous UTC day**, so run the stream across midnight UTC or trigger after one full day of data.
If `run_spark_daily_batch` fails with "permission denied ... docker.sock", add `group_add` with your docker group id (or `user: root`) to the airflow service.
Screenshots: **16** green DAG run, **17** `select * from daily_gold`.

## 6. Final gate
```bash
bash scripts/smoke_test.sh
```
Then go through section 16 of `docs/design/project_blueprint.md`, write the LinkedIn post (mention DEPI and instructor Mohamed Abdullah) from what you actually observed, and confirm `git ls-files .env` prints nothing.
