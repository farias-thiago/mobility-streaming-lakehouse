#!/usr/bin/env bash
# Create the topics and register the event contract in the Schema Registry with BACKWARD compatibility.
set -euo pipefail
cd "$(dirname "$0")/.."
rpk() { docker compose --env-file .env -f docker/compose.yaml exec -T redpanda rpk "$@"; }
rpk topic create mobility.trip-events.v1 -p 4 -r 1 2>/dev/null || true
rpk topic create mobility.trip-events.dlq -p 1 -r 1 2>/dev/null || true
rpk topic create mobility.zone-windows.v1 -p 1 -r 1 2>/dev/null || true
rpk topic create mobility.zone-alerts.v1 -p 1 -r 1 2>/dev/null || true
REG=http://localhost:18081
SUBJECT=mobility.trip-events.v1-value
curl -fsS -X PUT -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  --data '{"compatibility":"BACKWARD"}' "$REG/config/$SUBJECT" > /dev/null
python3 -c 'import json,sys; print(json.dumps({"schema": open("contracts/trip_event.avsc").read()}))' \
  | curl -fsS -X POST -H "Content-Type: application/vnd.schemaregistry.v1+json" --data @- "$REG/subjects/$SUBJECT/versions"
echo; rpk topic list
