#!/usr/bin/env bash
# End-to-end smoke test against a RUNNING stack. Reads only; never modifies data.
# Usage: scripts/smoke_test.sh            (set WAIT_SECONDS to allow warm-up, default 0)
# Exit code = number of failed checks.
set -uo pipefail

set -a; [[ -f .env ]] && source .env; set +a
PGUSER="${POSTGRES_USER:-quakewatch}"; PGDB="${POSTGRES_DB:-quakewatch_db}"
KBIN=/opt/kafka/bin
fail=0
ok()   { printf 'PASS  %s\n' "$1"; }
bad()  { printf 'FAIL  %s\n' "$1"; fail=$((fail+1)); }
check(){ local name="$1"; shift; if "$@" >/dev/null 2>&1; then ok "$name"; else bad "$name"; fi; }
psql_q(){ docker compose exec -T postgres psql -U "$PGUSER" -d "$PGDB" -tA -c "$1"; }

[[ "${WAIT_SECONDS:-0}" -gt 0 ]] && sleep "$WAIT_SECONDS"

check "containers healthy (scripts/health_check.sh)" bash scripts/health_check.sh

topics="$(docker compose exec -T kafka $KBIN/kafka-topics.sh --bootstrap-server kafka:9092 --list 2>/dev/null)"
for t in quake.raw quake.dlq quake.alerts; do
  grep -qx "$t" <<<"$topics" && ok "topic exists: $t" || bad "topic exists: $t"
done
docker compose exec -T kafka $KBIN/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic quake.raw 2>/dev/null \
  | grep -q "PartitionCount: 3" && ok "quake.raw has 3 partitions" || bad "quake.raw has 3 partitions"

# Data checks. Counts depend on live USGS volume, so these assert presence, not exact numbers.
events="$(psql_q 'SELECT COUNT(*) FROM earthquake_events' 2>/dev/null || echo 0)"
[[ "${events:-0}" -gt 0 ]] && ok "earthquake_events has rows ($events)" || bad "earthquake_events has rows"

newest="$(psql_q "SELECT COALESCE(EXTRACT(EPOCH FROM NOW()-MAX(ingest_time))::int, -1) FROM earthquake_events" 2>/dev/null || echo -1)"
[[ "${newest:--1}" -ge 0 && "${newest:--1}" -le 1800 ]] \
  && ok "latest ingest_time is ${newest}s old (<= 30 min)" || bad "latest ingest_time recent (got ${newest}s)"

aggs="$(psql_q 'SELECT COUNT(*) FROM earthquake_aggregates' 2>/dev/null || echo 0)"
[[ "${aggs:-0}" -gt 0 ]] && ok "earthquake_aggregates has rows ($aggs)" || bad "earthquake_aggregates has rows (needs a few minutes of data)"

dups="$(psql_q "SELECT COUNT(*) FROM (SELECT event_id FROM earthquake_events GROUP BY 1 HAVING COUNT(*)>1) d" 2>/dev/null || echo 1)"
[[ "$dups" == "0" ]] && ok "no duplicate event_id" || bad "no duplicate event_id"

check "dashboard answers on :${DASHBOARD_HOST_PORT:-8501}" curl -fsS "http://localhost:${DASHBOARD_HOST_PORT:-8501}/_stcore/health"

if docker compose ps -q airflow >/dev/null 2>&1 && [[ -n "$(docker compose ps -q airflow)" ]]; then
  docker compose exec -T airflow airflow dags list 2>/dev/null | grep -q quakewatch_daily_analytics \
    && ok "Airflow DAG discoverable" || bad "Airflow DAG discoverable"
fi

echo; echo "$fail check(s) failed"; exit "$fail"
