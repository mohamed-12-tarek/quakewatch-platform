#!/usr/bin/env bash
# Idempotently create and verify QuakeWatch Kafka topics.
# Runs inside the kafka-init container; exits non-zero if verification fails.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CONFIG_FILE="${TOPICS_CONFIG:-/config/kafka/topics.env}"
if [[ -f "${CONFIG_FILE}" ]]; then
  # shellcheck disable=SC1090
  source "${CONFIG_FILE}"
else
  echo "ERROR: topic config not found at ${CONFIG_FILE}" >&2
  exit 1
fi

KAFKA_BIN="${KAFKA_BIN:-/opt/kafka/bin}"
BOOTSTRAP="${KAFKA_BOOTSTRAP_SERVERS:-kafka:9092}"

echo "Waiting for Kafka at ${BOOTSTRAP} ..."
ready=0
for attempt in $(seq 1 60); do
  if "${KAFKA_BIN}/kafka-broker-api-versions.sh" --bootstrap-server "${BOOTSTRAP}" >/dev/null 2>&1; then
    ready=1
    break
  fi
  sleep 2
done
if [[ "${ready}" -ne 1 ]]; then
  echo "ERROR: Kafka did not become ready at ${BOOTSTRAP}" >&2
  exit 1
fi

create_topic() {
  local name="$1" partitions="$2" retention_ms="$3"
  echo "Creating topic '${name}' (partitions=${partitions}, retention.ms=${retention_ms})"
  "${KAFKA_BIN}/kafka-topics.sh" \
    --bootstrap-server "${BOOTSTRAP}" \
    --create --if-not-exists \
    --topic "${name}" \
    --partitions "${partitions}" \
    --replication-factor 1 \
    --config "retention.ms=${retention_ms}" \
    --config "cleanup.policy=delete" \
    --config "min.insync.replicas=1"
}

verify_topic() {
  local name="$1" partitions="$2" retention_ms="$3"
  local describe
  describe="$("${KAFKA_BIN}/kafka-topics.sh" --bootstrap-server "${BOOTSTRAP}" --describe --topic "${name}")"

  if ! grep -q "PartitionCount: ${partitions}" <<<"${describe}"; then
    echo "ERROR: topic '${name}' does not have ${partitions} partitions" >&2
    echo "${describe}" >&2
    return 1
  fi
  if ! grep -q "retention.ms=${retention_ms}" <<<"${describe}"; then
    echo "ERROR: topic '${name}' does not have retention.ms=${retention_ms}" >&2
    echo "${describe}" >&2
    return 1
  fi
  echo "OK: topic '${name}' verified (${partitions} partitions, retention.ms=${retention_ms})"
}

while IFS='|' read -r name partitions retention_ms description; do
  [[ -z "${name}" ]] && continue
  create_topic "${name}" "${partitions}" "${retention_ms}"
done <<<"${QUAKEWATCH_TOPICS}"

echo
echo "Topic verification:"
"${KAFKA_BIN}/kafka-topics.sh" --bootstrap-server "${BOOTSTRAP}" --list

while IFS='|' read -r name partitions retention_ms description; do
  [[ -z "${name}" ]] && continue
  verify_topic "${name}" "${partitions}" "${retention_ms}"
done <<<"${QUAKEWATCH_TOPICS}"

echo "All topics created and verified."
