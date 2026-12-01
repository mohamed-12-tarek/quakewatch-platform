#!/bin/sh
# Remove EMPTY Structured Streaming offset/commit files left by an unclean shutdown
# (host sleep, Docker daemon hang, kill -9 while Spark was writing).
#
# An empty `offsets/N` makes Spark fail with "Incomplete log file" on every start,
# so the container crash-loops forever. Deleting the empty file is safe: Spark
# re-plans batch N from the last committed offsets, and every sink here is
# idempotent (PostgreSQL upserts, deterministic ids, file-sink batch log).
#
# Only zero-byte files under offsets/ and commits/ are touched (plus their Hadoop
# `.N.crc` sidecar). State-store files and anything non-empty are left alone.
#
# Usage: repair_checkpoints.sh [checkpoint_root]   (default $SPARK_CHECKPOINT_ROOT or /checkpoints)
# POSIX sh on purpose: it also runs in a throwaway alpine container against the volume.
root="${1:-${SPARK_CHECKPOINT_ROOT:-/checkpoints}}"
[ -d "$root" ] || { echo "[checkpoint-repair] $root not found, nothing to do"; exit 0; }

count=0
for file in $(find "$root" -type f -size 0 \( -path '*/offsets/*' -o -path '*/commits/*' \) -print); do
  dir=$(dirname "$file"); base=$(basename "$file")
  echo "[checkpoint-repair] removing empty metadata file: $file"
  rm -f -- "$file" "$dir/.$base.crc"
  count=$((count + 1))
done
echo "[checkpoint-repair] removed $count empty file(s) under $root"
