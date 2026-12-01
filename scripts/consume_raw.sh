#!/usr/bin/env bash
# Consume a sample of valid normalized events from quake.raw.
set -euo pipefail
KAFKA_BIN="${KAFKA_BIN:-/opt/kafka/bin}"
BOOTSTRAP="${KAFKA_BOOTSTRAP_SERVERS:-kafka:9092}"
MAX_MESSAGES="${MAX_MESSAGES:-5}"

exec "${KAFKA_BIN}/kafka-console-consumer.sh" \
  --bootstrap-server "${BOOTSTRAP}" \
  --topic quake.raw \
  --from-beginning \
  --max-messages "${MAX_MESSAGES}" \
  --timeout-ms 15000 \
  --property print.key=true \
  --property key.separator=" | "
