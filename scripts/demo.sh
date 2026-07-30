#!/usr/bin/env bash
#
# Live demo: ingests from four structurally different public APIs and prints what happened.
#
# Usage:  ./scripts/demo.sh [base-url]     (default http://localhost:8080)
#
# Unlike the test suite, this hits the real internet. It is the demonstration that the design is
# generic against APIs nobody here controls, rather than against stubs shaped to fit it.

set -euo pipefail

BASE="${1:-http://localhost:8080}"
BOLD=$'\033[1m'; DIM=$'\033[2m'; GREEN=$'\033[32m'; RED=$'\033[31m'; YELLOW=$'\033[33m'; OFF=$'\033[0m'

have_jq() { command -v jq >/dev/null 2>&1; }

if ! have_jq; then
  echo "${YELLOW}jq is not installed; output will be raw JSON.${OFF}"
fi

pretty() { if have_jq; then jq "${1:-.}"; else cat; fi; }

banner() { printf '\n%s=== %s ===%s\n' "$BOLD" "$1" "$OFF"; }

wait_for_service() {
  banner "Waiting for $BASE"
  for _ in $(seq 1 60); do
    if curl -fsS "$BASE/actuator/health" >/dev/null 2>&1; then
      echo "${GREEN}Service is up.${OFF}"
      return 0
    fi
    sleep 2
  done
  echo "${RED}Service did not become healthy at $BASE${OFF}" >&2
  exit 1
}

# Polls a run to a terminal state. Ingestion is asynchronous, so the trigger returns a run id and
# the outcome has to be waited for -- which is also how a real caller would use this API.
await_run() {
  local run_id="$1" source="$2"
  for _ in $(seq 1 90); do
    local body status
    body=$(curl -fsS "$BASE/api/v1/runs/$run_id" 2>/dev/null || echo '{}')
    if have_jq; then
      status=$(printf '%s' "$body" | jq -r '.status // "PENDING"')
    else
      status=$(printf '%s' "$body" | grep -o '"status":"[A-Z]*"' | head -1 | cut -d'"' -f4)
      status="${status:-PENDING}"
    fi
    case "$status" in
      SUCCEEDED|PARTIAL|FAILED|CANCELLED)
        local colour="$GREEN"
        [ "$status" = "FAILED" ] && colour="$RED"
        [ "$status" = "PARTIAL" ] && colour="$YELLOW"
        printf '  %s%-9s%s %s\n' "$colour" "$status" "$OFF" "$source"
        if have_jq; then
          printf '%s' "$body" | jq -r '"    pages=\(.pagesFetched) requests=\(.httpRequests) "
            + "extracted=\(.recordsExtracted) new=\(.recordsNew) updated=\(.recordsUpdated) "
            + "unchanged=\(.recordsUnchanged) stop=\(.stopReason) in \(.durationMs)ms"
            + (if .errorMessage then "\n    error: \(.errorMessage)" else "" end)'
        fi
        return 0
        ;;
    esac
    sleep 1
  done
  echo "  ${RED}TIMEOUT${OFF} $source (run $run_id)"
}

trigger() {
  local source="$1" response run_id
  response=$(curl -fsS -X POST "$BASE/api/v1/sources/$source/ingest" 2>/dev/null || echo '{}')
  if have_jq; then
    run_id=$(printf '%s' "$response" | jq -r '.runId // empty')
  else
    run_id=$(printf '%s' "$response" | grep -o '"runId":"[^"]*"' | cut -d'"' -f4)
  fi
  if [ -z "$run_id" ]; then
    echo "  ${RED}could not trigger $source${OFF}: $response"
    return 0
  fi
  await_run "$run_id" "$source"
}

wait_for_service

banner "Registered sources"
curl -fsS "$BASE/api/v1/sources" | pretty '[.[] | {name, authType, paginationType, incremental, sinks}]'

banner "Ingesting from four live public APIs"
echo "${DIM}Each is structurally different: cursor-in-body, offset window, Link header, query-param key.${OFF}"
for source in rickandmorty-characters pokeapi-pokemon github-spring-boot-issues nasa-apod; do
  trigger "$source"
done

banner "Idempotency check — re-running an unchanged source"
echo "${DIM}Expect new=0 and unchanged>0: the upsert makes a repeat run a no-op.${OFF}"
trigger rickandmorty-characters

banner "Sample of what was stored"
curl -fsS "$BASE/api/v1/sources/rickandmorty-characters/records?limit=2" \
  | pretty '{count, items: [.items[] | {naturalKey, revision, name: .payload.name, species: .payload.species}]}'

banner "Registering a brand-new source at run time — no code, no redeploy"
echo "${DIM}A fifth API the service has never seen, added by POSTing YAML.${OFF}"
curl -fsS -X POST "$BASE/api/v1/sources" \
  -H 'Content-Type: application/yaml' \
  --data-binary @- <<'YAML' | pretty '{name, paginationType, authType}'
name: usgs-earthquakes
displayName: "USGS — recent earthquakes"
description: GeoJSON feed of recent seismic events. Registered at run time to show extensibility.
tags: [runtime-registered, geojson]
request:
  baseUrl: https://earthquake.usgs.gov
  path: /fdsnws/event/1/query
  query:
    format: geojson
    limit: "50"
    orderby: time
auth:
  type: none
pagination:
  type: none
extraction:
  recordsPath: $.features
  idPath: $.id
  timestampPath: $.properties.time
http:
  requestsPerSecond: 2
YAML

trigger usgs-earthquakes

banner "Service totals"
curl -fsS "$BASE/api/v1/stats" | pretty

banner "Recent runs"
curl -fsS "$BASE/api/v1/runs?limit=8" \
  | pretty '[.[] | {source, status, records: .recordsExtracted, pages: .pagesFetched, stop: .stopReason}]'

printf '\n%sDone.%s Swagger UI: %s/swagger-ui.html\n' "$BOLD" "$OFF" "$BASE"
