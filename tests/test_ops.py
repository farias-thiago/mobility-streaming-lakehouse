"""The batch checks' SQL, built from the contract: what CI can check without a running Trino."""

import yaml

from mobility_lakehouse import ops


def test_every_quality_bound_in_the_contract_has_a_query():
    contract = yaml.safe_load(ops.CONTRACT.read_text())
    assert set(contract["quality"]) == set(ops.quality_sql(contract))
    assert all("max" in bound for bound in contract["quality"].values())


def test_rule_violations_query_negates_every_contract_rule():
    contract = yaml.safe_load(ops.CONTRACT.read_text())
    sql = ops.quality_sql(contract)["contract_rule_violations_in_bronze"]
    for rule in contract["rules"]:
        assert f"NOT ({rule['sql']})" in sql


def test_backfill_rebuilds_exactly_one_day_with_the_stream_window_rule():
    delete, insert = ops.backfill_sql("2026-09-02")
    for statement in (delete, insert):
        assert "TIMESTAMP '2026-09-02 00:00:00'" in statement
        assert "+ INTERVAL '1' DAY" in statement
    # same 5-minute window as the Flink job and trino/reconcile.sql, and the too-late events stay out
    assert "(minute(event_time) % 5) * INTERVAL '1' MINUTE" in insert
    assert "NOT EXISTS (SELECT 1 FROM silver.late_events" in insert
    assert "(minute(event_time) % 5) * INTERVAL '1' MINUTE" in (ops.ROOT / "trino" / "reconcile.sql").read_text()
