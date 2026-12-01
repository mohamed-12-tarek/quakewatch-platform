#!/usr/bin/env bash
# Describe QuakeWatch topics, partitions, and retention overrides.
set -euo pipefail
KAFKA_BIN="${KAFKA_BIN:-/opt/kafka/bin}"
BOOTSTRAP="${KAFKA_BOOTSTRAP_SERVERS:-kafka:9092}"

for topic in quake.raw quake.dlq quake.alerts; do
  echo "=================================================================="
  echo "Topic: ${topic}"
  echo "=================================================================="
  "${KAFKA_BIN}/kafka-topics.sh" --bootstrap-server "${BOOTSTRAP}" --describe --topic "${topic}"
  echo
done

echo "Consumer groups:"
"${KAFKA_BIN}/kafka-consumer-groups.sh" --bootstrap-server "${BOOTSTRAP}" --list || true
