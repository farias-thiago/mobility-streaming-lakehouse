-- Run history of the batch checks (mobility_lakehouse.ops, scheduled by Airflow): one row per run or per check.
CREATE SCHEMA IF NOT EXISTS iceberg.ops;

CREATE TABLE IF NOT EXISTS iceberg.ops.reconciliation_runs (
  run_id VARCHAR, checked_at TIMESTAMP(6) WITH TIME ZONE, silver_windows BIGINT, bronze_rows BIGINT,
  late_rows BIGINT, differing_windows BIGINT
);

CREATE TABLE IF NOT EXISTS iceberg.ops.dq_results (
  run_id VARCHAR, checked_at TIMESTAMP(6) WITH TIME ZONE, check_name VARCHAR, value DOUBLE, max_allowed DOUBLE,
  ok BOOLEAN
);

CREATE TABLE IF NOT EXISTS iceberg.ops.maintenance_runs (
  run_id VARCHAR, ran_at TIMESTAMP(6) WITH TIME ZONE, table_name VARCHAR, files_before BIGINT, files_after BIGINT,
  bytes_before BIGINT, bytes_after BIGINT, snapshots_before BIGINT, snapshots_after BIGINT, seconds DOUBLE
);
