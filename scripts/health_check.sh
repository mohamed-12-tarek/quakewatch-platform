#!/usr/bin/env bash
# Report the state of every QuakeWatch container. Exit 1 if a required one is not healthy.
# Usage: scripts/health_check.sh
set -uo pipefail

REQUIRED=(kafka postgres nifi spark-streaming dashboard)   # must be running (healthy where a check exists)
status=0

printf '%-18s %-12s %s\n' SERVICE STATE HEALTH
for svc in "${REQUIRED[@]}"; do
  cid="$(docker compose ps -q "$svc" 2>/dev/null)"
  if [[ -z "$cid" ]]; then
    printf '%-18s %-12s %s\n' "$svc" "missing" "-"; status=1; continue
  fi
  state="$(docker inspect -f '{{.State.Status}}' "$cid")"
  health="$(docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{else}}n/a{{end}}' "$cid")"
  printf '%-18s %-12s %s\n' "$svc" "$state" "$health"
  [[ "$state" == "running" && ( "$health" == "healthy" || "$health" == "n/a" ) ]] || status=1
done

# One-shot jobs must have exited 0.
for job in kafka-init nifi-flow-deploy; do
  cid="$(docker compose ps -a -q "$job" 2>/dev/null)"
  if [[ -z "$cid" ]]; then printf '%-18s %-12s %s\n' "$job" "missing" "-"; status=1; continue; fi
  code="$(docker inspect -f '{{.State.ExitCode}}' "$cid")"
  st="$(docker inspect -f '{{.State.Status}}' "$cid")"
  printf '%-18s %-12s exit=%s\n' "$job" "$st" "$code"
  [[ "$st" == "exited" && "$code" == "0" ]] || status=1
done

exit "$status"
