"""The batch side of the platform, run by Airflow (airflow/dags): reconciliation, data quality, Iceberg maintenance,
backfill of a day and the monthly baseline retrain. Every run leaves a row in an ops table, so the history of the
checks is queryable next to the data they checked.

The functions take plain arguments and return plain dicts; the DAGs only decide when to run them and fail the task
when a result says so. Locally they run from the host (Trino on localhost); in the Airflow container
MOBILITY_TRINO_HOST points them at the trino service.
"""

from __future__ import annotations

import time

import yaml

from mobility_lakehouse.flink import ROOT, trino

CONTRACT = ROOT / "contracts" / "trip_event.contract.yaml"
MAINTAINED = ["bronze.trip_events", "bronze.trip_events_rejected", "silver.zone_demand_5m", "silver.late_events",
              "gold.zone_demand_1h"]  # fmt: skip


def _q(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


# ---------- reconciliation: streaming = batch ----------


def reconcile(run_id: str) -> dict:
    """Recompute silver's 5-minute windows from bronze (minus the too-late events); record and return the gap."""
    differing = trino((ROOT / "trino" / "reconcile.sql").read_text())
    counts = trino(
        "SELECT (SELECT count(*) FROM silver.zone_demand_5m), (SELECT count(*) FROM bronze.trip_events), "
        "(SELECT count(*) FROM silver.late_events)"
    )[0]
    out = {"run_id": run_id, "silver_windows": counts[0], "bronze_rows": counts[1], "late_rows": counts[2],
           "differing_windows": len(differing), "sample": [list(map(str, r)) for r in differing[:5]]}  # fmt: skip
    trino(
        "INSERT INTO ops.reconciliation_runs VALUES ("
        f"{_q(run_id)}, current_timestamp(6), {out['silver_windows']}, {out['bronze_rows']}, {out['late_rows']}, "
        f"{out['differing_windows']})"
    )
    return out


# ---------- data quality, driven by the contract ----------


def quality_sql(contract: dict) -> dict[str, str]:
    """One query per check; each returns a single number that the contract bounds."""
    rules = " OR ".join(f"NOT ({r['sql']})" for r in contract["rules"])
    return {
        "processing_latency_p99_seconds": (
            "SELECT approx_percentile(to_unixtime(processed_at) - to_unixtime(kafka_timestamp), 0.99) "
            "FROM bronze.trip_events"
        ),
        "dead_letter_share": (
            "SELECT CAST(r AS DOUBLE) / (r + b) FROM (SELECT (SELECT count(*) FROM bronze.trip_events_rejected) r, "
            "(SELECT count(*) FROM bronze.trip_events) b)"
        ),
        "late_share": (
            "SELECT CAST((SELECT count(*) FROM silver.late_events) AS DOUBLE) "
            "/ (SELECT count(*) FROM bronze.trip_events)"
        ),
        "contract_rule_violations_in_bronze": f"SELECT count(*) FROM bronze.trip_events WHERE {rules}",
        "duplicate_event_ids_in_bronze": "SELECT count(*) - count(DISTINCT event_id) FROM bronze.trip_events",
        "bronze_hours_without_silver": (
            "SELECT count(*) FROM (SELECT DISTINCT date_trunc('hour', event_time) h FROM bronze.trip_events) b "
            "WHERE NOT EXISTS (SELECT 1 FROM silver.zone_demand_5m s WHERE date_trunc('hour', s.window_start) = b.h)"
        ),
        "gold_alert_share": (
            "SELECT CAST(count_if(alert_kind IS NOT NULL) AS DOUBLE) / count(*) FROM gold.zone_demand_1h"
        ),
        "gold_windows_without_baseline_share": (
            "SELECT CAST(count_if(baseline_median IS NULL) AS DOUBLE) / count(*) FROM gold.zone_demand_1h"
        ),
    }


def quality(run_id: str) -> dict:
    contract = yaml.safe_load(CONTRACT.read_text())
    bounds, queries = contract["quality"], quality_sql(contract)
    assert set(bounds) == set(queries), "every bound in the contract needs a query, and every query a bound"
    results = []
    for name, sql in queries.items():
        value = float(trino(sql)[0][0] or 0)
        limit = float(bounds[name]["max"])
        results.append({"check": name, "value": value, "max": limit, "ok": value <= limit})
    values = ", ".join(
        f"({_q(run_id)}, current_timestamp(6), {_q(r['check'])}, {r['value']!r}, {r['max']!r}, {str(r['ok']).lower()})"
        for r in results
    )
    trino(f"INSERT INTO ops.dq_results VALUES {values}")
    return {"run_id": run_id, "results": results, "failed": [r["check"] for r in results if not r["ok"]]}


# ---------- Iceberg maintenance ----------


def table_files(table: str) -> tuple[int, int, int]:
    """(data files, total bytes, snapshots) of an Iceberg table, from its metadata tables."""
    schema, name = table.split(".")
    files, size = trino(f'SELECT count(*), coalesce(sum(file_size_in_bytes), 0) FROM {schema}."{name}$files"')[0]
    snaps = trino(f'SELECT count(*) FROM {schema}."{name}$snapshots"')[0][0]
    return int(files), int(size), int(snaps)


def maintain(table: str, run_id: str, retention: str = "1h") -> dict:
    """Compact small files, expire old snapshots, remove orphan files; record files and snapshots before and after."""
    before, started = table_files(table), time.time()
    trino(f"ALTER TABLE {table} EXECUTE optimize(file_size_threshold => '64MB')")
    trino(f"ALTER TABLE {table} EXECUTE expire_snapshots(retention_threshold => '{retention}')")
    trino(f"ALTER TABLE {table} EXECUTE remove_orphan_files(retention_threshold => '{retention}')")
    after, seconds = table_files(table), round(time.time() - started, 1)
    trino(
        "INSERT INTO ops.maintenance_runs VALUES ("
        f"{_q(run_id)}, current_timestamp(6), {_q(table)}, {before[0]}, {after[0]}, {before[1]}, {after[1]}, "
        f"{before[2]}, {after[2]}, {seconds})"
    )
    return {"table": table, "files": [before[0], after[0]], "bytes": [before[1], after[1]],
            "snapshots": [before[2], after[2]], "seconds": seconds}  # fmt: skip


# ---------- backfill: rebuild one day of silver from bronze ----------


def backfill_sql(day: str) -> list[str]:
    """Delete the day's silver windows, then recompute them from bronze minus the too-late events.

    Same rules as the stream: 5-minute windows on event time, pickups, dropoffs, revenue from TRIP_ENDED totals, last
    arrival = latest Kafka timestamp in the window.
    """
    lo, hi = f"TIMESTAMP '{day} 00:00:00'", f"TIMESTAMP '{day} 00:00:00' + INTERVAL '1' DAY"
    window = "date_trunc('minute', event_time) - (minute(event_time) % 5) * INTERVAL '1' MINUTE"
    return [
        f"DELETE FROM silver.zone_demand_5m WHERE window_start >= {lo} AND window_start < {hi}",
        f"""INSERT INTO silver.zone_demand_5m
        SELECT zone_id, {window} AS window_start,
               count_if(event_type = 'TRIP_STARTED'), count_if(event_type = 'TRIP_ENDED'),
               CAST(coalesce(sum(CAST(total_amount AS DECIMAL(12, 2))) FILTER (WHERE event_type = 'TRIP_ENDED'), 0)
                    AS DECIMAL(18, 2)),
               max(kafka_timestamp)
        FROM bronze.trip_events b
        WHERE {window} >= {lo} AND {window} < {hi}
          AND NOT EXISTS (SELECT 1 FROM silver.late_events l WHERE l.event_id = b.event_id)
        GROUP BY 1, 2""",
    ]


def backfill(day: str, run_id: str) -> dict:
    before = trino(f"SELECT count(*) FROM silver.zone_demand_5m WHERE CAST(window_start AS DATE) = DATE '{day}'")[0][0]
    for statement in backfill_sql(day):
        trino(statement)
    after = trino(f"SELECT count(*) FROM silver.zone_demand_5m WHERE CAST(window_start AS DATE) = DATE '{day}'")[0][0]
    return {"run_id": run_id, "day": day, "windows_before": before, "windows_after": after}


def corrupt(day: str, share: float = 0.2) -> int:
    """For the backfill demo only: delete a share of one day's silver windows, as a bad deploy might."""
    trino(
        f"DELETE FROM silver.zone_demand_5m WHERE CAST(window_start AS DATE) = DATE '{day}' "
        f"AND mod(zone_id, {round(1 / share)}) = 0"
    )
    return trino("SELECT count(*) FROM silver.zone_demand_5m")[0][0]


def ensure_ops_tables() -> None:
    trino((ROOT / "trino" / "ops.sql").read_text())
