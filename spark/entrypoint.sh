#!/usr/bin/env bash
set -euo pipefail

# Self-heal checkpoints truncated by an unclean shutdown (never block startup).
sh /opt/quakewatch/spark/repair_checkpoints.sh || true

exec /opt/spark/bin/spark-submit \
  --master "local[2]" \
  --driver-memory "${SPARK_DRIVER_MEMORY:-768m}" \
  --executor-memory "${SPARK_EXECUTOR_MEMORY:-768m}" \
  --conf spark.driver.bindAddress=0.0.0.0 \
  --conf spark.ui.port=4040 \
  /opt/quakewatch/spark/jobs/streaming_job.py
