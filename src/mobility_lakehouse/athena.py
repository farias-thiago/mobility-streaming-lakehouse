"""Athena vs Trino on the AWS tables: two engines, one set of Iceberg files, the same numbers.

    MOBILITY_CATALOG=aws python -m mobility_lakehouse.athena

Athena runs in the workgroup Terraform made (1 GiB scan limit per query) with the runner user's key from
terraform/runner.env, so this also proves that key can do its job and nothing more is needed. Each query's bytes
scanned are recorded: Athena bills by them. The result goes to data/athena_vs_trino.json.
"""

from __future__ import annotations

import json
import os
import subprocess
import time

from mobility_lakehouse.flink import ROOT, trino
from mobility_lakehouse.produce import DATA

CHECKS = {
    "bronze_rows": "SELECT count(*) FROM bronze.trip_events",
    "bronze_distinct_event_ids": "SELECT count(DISTINCT event_id) FROM bronze.trip_events",
    "rejected_rows": "SELECT count(*) FROM bronze.trip_events_rejected",
    "silver_windows": "SELECT count(*) FROM silver.zone_demand_5m",
    "silver_pickups": "SELECT sum(pickups) FROM silver.zone_demand_5m",
    "silver_revenue": "SELECT CAST(sum(revenue) AS VARCHAR) FROM silver.zone_demand_5m",
    "late_events": "SELECT count(*) FROM silver.late_events",
    "gold_windows": "SELECT count(*) FROM gold.zone_demand_1h",
    "gold_alert_windows": "SELECT count(*) FROM gold.zone_demand_1h WHERE alert_kind IS NOT NULL",
}


def runner_env() -> dict:
    env = dict(line.split("=", 1) for line in (ROOT / "terraform" / "runner.env").read_text().split())
    base = {k: v for k, v in os.environ.items() if k not in ("AWS_PROFILE", "AWS_DEFAULT_PROFILE")}
    return base | {
        "AWS_ACCESS_KEY_ID": env["RUNNER_AWS_ACCESS_KEY_ID"],
        "AWS_SECRET_ACCESS_KEY": env["RUNNER_AWS_SECRET_ACCESS_KEY"],
        "AWS_REGION": env["RUNNER_AWS_REGION"],
    }


def _athena_cli(*args: str) -> dict:
    out = subprocess.run(["aws", "--output", "json", "athena", *args], env=runner_env(), check=True,
                         capture_output=True, text=True)  # fmt: skip
    return json.loads(out.stdout)


def athena(sql: str, workgroup: str = "mobility-lakehouse") -> tuple[str, int]:
    """Run one query in Athena; return the single value and the bytes it scanned."""
    qid = _athena_cli("start-query-execution", "--work-group", workgroup, "--query-string", sql)["QueryExecutionId"]
    while True:
        ex = _athena_cli("get-query-execution", "--query-execution-id", qid)["QueryExecution"]
        if ex["Status"]["State"] in ("SUCCEEDED", "FAILED", "CANCELLED"):
            break
        time.sleep(1)
    if ex["Status"]["State"] != "SUCCEEDED":
        raise RuntimeError(f"{sql}: {ex['Status'].get('StateChangeReason')}")
    rows = _athena_cli("get-query-results", "--query-execution-id", qid)["ResultSet"]["Rows"]
    return rows[1]["Data"][0].get("VarCharValue", ""), int(ex["Statistics"].get("DataScannedInBytes", 0))


def main() -> None:
    results, scanned = {}, 0
    for name, sql in CHECKS.items():
        a, b = athena(sql)
        t = str(trino(sql)[0][0])
        scanned += b
        results[name] = {"athena": a, "trino": t, "equal": a == t, "athena_bytes_scanned": b}
        print(f"{name:28} athena={a:>14} trino={t:>14} {'equal' if a == t else 'DIFFERENT'}  ({b / 1e6:.1f} MB)")
    out = {"checks": results, "all_equal": all(r["equal"] for r in results.values()),
           "athena_bytes_scanned": scanned, "athena_cost_usd_at_5_per_tb": round(scanned / 1e12 * 5, 6)}  # fmt: skip
    (DATA / "athena_vs_trino.json").write_text(json.dumps(out, indent=2) + "\n")
    print(json.dumps({k: v for k, v in out.items() if k != "checks"}))


if __name__ == "__main__":
    main()
