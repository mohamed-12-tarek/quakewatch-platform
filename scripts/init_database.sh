#!/usr/bin/env bash
# Re-apply the idempotent QuakeWatch schema to the running PostgreSQL container.
# Safe to run repeatedly: all statements use IF NOT EXISTS.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
POSTGRES_USER="${POSTGRES_USER:-quakewatch}"
POSTGRES_DB="${POSTGRES_DB:-quakewatch_db}"

echo "Applying schema to ${POSTGRES_DB} as ${POSTGRES_USER} ..."
docker compose exec -T postgres \
  psql -v ON_ERROR_STOP=1 -U "${POSTGRES_USER}" -d "${POSTGRES_DB}" \
  < "${ROOT_DIR}/database/init/001_create_tables.sql"

echo "Schema applied."
docker compose exec -T postgres \
  psql -U "${POSTGRES_USER}" -d "${POSTGRES_DB}" -c "\dt"
