"""The batch side of the streaming lakehouse: checks that prove the stream, upkeep that keeps Iceberg fast, and the
monthly retrain of the anomaly baseline. The logic lives in mobility_lakehouse.ops and .anomaly (tested there); these
DAGs decide when it runs and turn a bad result into a failed task.

Assets are the tables themselves (trino://...), so data quality runs whenever a reconciliation has been recorded, and
OpenLineage reports every task's inputs and outputs to Marquez.
"""

from __future__ import annotations

from datetime import datetime

from airflow.sdk import Asset, Param, dag, task
from airflow.sdk.exceptions import AirflowFailException

from mobility_lakehouse import anomaly, ops

START = datetime(2026, 12, 1)


def table(name: str) -> Asset:
    schema, tbl = name.split(".")
    return Asset(f"trino://trino:8080/iceberg/{schema}/{tbl}")


BRONZE, REJECTED = table("bronze.trip_events"), table("bronze.trip_events_rejected")
SILVER, LATE, GOLD = table("silver.zone_demand_5m"), table("silver.late_events"), table("gold.zone_demand_1h")
RECONCILIATIONS, DQ_RESULTS = table("ops.reconciliation_runs"), table("ops.dq_results")
MAINTENANCE = table("ops.maintenance_runs")
BASELINE = Asset("postgres://catalog-db:5432/features/public/zone_baseline")


@task(inlets=[BRONZE, LATE, SILVER], outlets=[RECONCILIATIONS])
def reconcile(run_id: str | None = None) -> dict:
    ops.ensure_ops_tables()
    result = ops.reconcile(run_id)
    if result["differing_windows"]:
        raise AirflowFailException(f"stream and batch differ on {result['differing_windows']} windows: {result}")
    return result


@dag(schedule="@hourly", start_date=START, catchup=False, tags=["checks"])
def reconcile_streaming_vs_batch():
    """Silver's 5-minute windows must equal a batch recompute from bronze minus the too-late events."""
    reconcile()


@dag(schedule=[RECONCILIATIONS], start_date=START, catchup=False, tags=["checks"])
def data_quality():
    """The contract's quality bounds (contracts/trip_event.contract.yaml), after every recorded reconciliation."""

    @task(inlets=[BRONZE, REJECTED, LATE, SILVER, GOLD], outlets=[DQ_RESULTS])
    def check(run_id: str | None = None) -> dict:
        ops.ensure_ops_tables()
        result = ops.quality(run_id)
        if result["failed"]:
            raise AirflowFailException(f"quality bounds broken: {result['failed']}")
        return result

    check()


@dag(schedule="@daily", start_date=START, catchup=False, tags=["upkeep"])
def iceberg_maintenance():
    """Compact small files, expire old snapshots and remove orphan files on every table the stream writes."""

    @task
    def tables() -> list[str]:
        ops.ensure_ops_tables()
        return ops.MAINTAINED

    @task(outlets=[MAINTENANCE], max_active_tis_per_dag=1)  # one table at a time: Trino has 2 GB here
    def maintain(name: str, run_id: str | None = None) -> dict:
        return ops.maintain(name, run_id)

    maintain.expand(name=tables())


@dag(
    schedule=None,
    start_date=START,
    catchup=False,
    tags=["repair"],
    params={"day": Param("2026-09-02", type="string", format="date", description="day of silver to rebuild")},
)
def backfill_silver_day():
    """Rebuild one day of silver from bronze, then prove the whole table equals the batch recompute again."""

    @task(inlets=[BRONZE, LATE], outlets=[SILVER])
    def rebuild(params: dict | None = None, run_id: str | None = None) -> dict:
        return ops.backfill(params["day"], run_id)

    rebuild() >> reconcile()


@dag(
    schedule="@monthly",
    start_date=START,
    catchup=False,
    tags=["model"],
    params={"month": Param("", type="string", description="YYYY-MM; empty = the month the run starts")},
)
def retrain_baseline():
    """The anomaly baseline in force for a month, learned from the 13 weeks before it and loaded for the scoring job."""

    @task(outlets=[BASELINE])
    def retrain(params: dict | None = None, data_interval_end: datetime | None = None) -> dict:
        month = params["month"] or data_interval_end.strftime("%Y-%m")
        result = anomaly.retrain(month)
        if not result["rows"]:
            raise AirflowFailException(f"no baseline rows for {month}")
        return result

    retrain()


reconcile_streaming_vs_batch()
data_quality()
iceberg_maintenance()
backfill_silver_day()
retrain_baseline()
