#!/usr/bin/env bash
# End-to-end smoke test of the stack: Flink SQL writes a row to an Iceberg table through the REST catalog
# (data files on S3), then Trino reads the same table. Proves the jars, the catalog and the S3 wiring agree.
set -euo pipefail
cd "$(dirname "$0")/.."
COMPOSE="docker compose --env-file .env -f docker/compose.yaml --profile query"
MARK="smoke-$(date +%s)"

cat > /tmp/mobility_smoke.sql <<SQL
CREATE CATALOG lake WITH (
  'type' = 'iceberg',
  'catalog-type' = 'rest',
  'uri' = 'http://iceberg-rest:8181',
  'warehouse' = 's3://warehouse/',
  'io-impl' = 'org.apache.iceberg.aws.s3.S3FileIO',
  's3.endpoint' = 'http://seaweedfs:8333',
  's3.path-style-access' = 'true',
  'client.region' = 'us-east-1'
);
CREATE DATABASE IF NOT EXISTS lake.smoke;
CREATE TABLE IF NOT EXISTS lake.smoke.ping (mark STRING, written_at TIMESTAMP(3));
SET 'table.dml-sync' = 'true';
INSERT INTO lake.smoke.ping VALUES ('${MARK}', CURRENT_TIMESTAMP);
SQL

$COMPOSE cp /tmp/mobility_smoke.sql jobmanager:/tmp/smoke.sql
$COMPOSE exec -T jobmanager ./bin/sql-client.sh -f /tmp/smoke.sql > /tmp/mobility_smoke.log 2>&1 \
  || { tail -40 /tmp/mobility_smoke.log; exit 1; }

found=$($COMPOSE exec -T trino trino --output-format=TSV \
  --execute "SELECT count(*) FROM iceberg.smoke.ping WHERE mark = '${MARK}'")
if [[ "$found" == "1" ]]; then
  echo "smoke OK: Flink wrote ${MARK} to Iceberg and Trino read it"
else
  echo "smoke FAILED: Trino found '${found}' rows for ${MARK}"; exit 1
fi
