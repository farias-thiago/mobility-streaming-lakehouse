"""Check the lakehouse against the replay's ground truth (data/replay/manifest.json and events.parquet).

    python -m mobility_lakehouse.verify bronze
    python -m mobility_lakehouse.verify silver

Bronze must hold every valid event exactly once, and the rejected table exactly the injected contract breaks.
The per zone × event type comparison catches the wrong events arriving even when the totals happen to match.
"""

from __future__ import annotations

import argparse
import json
import sys
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

import pandas as pd

from mobility_lakehouse.flink import trino
from mobility_lakehouse.produce import REPLAY


def expected_bronze(log: pd.DataFrame) -> pd.DataFrame:
    """Valid first copies: what bronze must contain."""
    return log[~log["is_duplicate"] & log["invalid_rule"].isna()]


def compare_counts(expected: pd.Series, actual: pd.Series) -> pd.DataFrame:
    """Rows where the two keyed counts differ (missing keys count as 0)."""
    both = pd.concat([expected.rename("expected"), actual.rename("actual")], axis=1).fillna(0).astype("int64")
    return both[both["expected"] != both["actual"]]


def dlq_committed(topic: str = "mobility.trip-events.dlq", bootstrap: str = "localhost:19092") -> dict[str, int]:
    """Count dead letters per rule, reading committed transactions only (aborted retries must not count)."""
    import uuid  # noqa: PLC0415

    from confluent_kafka import Consumer, TopicPartition  # noqa: PLC0415

    c = Consumer({"bootstrap.servers": bootstrap, "group.id": f"verify-{uuid.uuid4()}", "enable.auto.commit": False,
                  "isolation.level": "read_committed", "auto.offset.reset": "earliest"})  # fmt: skip
    c.assign([TopicPartition(topic, 0, 0)])
    rules: dict[str, int] = {}
    idle = 0
    while idle < 5:
        msg = c.poll(1.0)
        if msg is None:
            idle += 1
            continue
        if msg.error():
            continue
        idle = 0
        rule = json.loads(msg.value())["rule"]
        rules[rule] = rules.get(rule, 0) + 1
    c.close()
    return rules


def bronze() -> dict:
    m = json.loads((REPLAY / "manifest.json").read_text())
    log = pd.read_parquet(REPLAY / "events.parquet")
    total, distinct = trino("SELECT count(*), count(DISTINCT event_id) FROM bronze.trip_events")[0]
    rejected = dict(trino("SELECT rule, count(*) FROM bronze.trip_events_rejected GROUP BY 1"))
    dlq = dlq_committed()
    by_key = trino("SELECT zone_id, event_type, count(*) FROM bronze.trip_events GROUP BY 1, 2")
    actual = pd.Series({(z, t): n for z, t, n in by_key})
    expected = expected_bronze(log).groupby(["zone_id", "event_type"]).size()
    diff = compare_counts(expected, actual)
    checks = {
        "bronze_rows": (total, m["expected_bronze"]),
        "bronze_distinct_event_ids": (distinct, m["expected_bronze"]),
        "rejected_rows": (sum(rejected.values()), m["invalid"]),
        "rejected_by_rule": (rejected, m["invalid_by_rule"]),
        "dead_letter_topic_by_rule": (dlq, m["invalid_by_rule"]),
        "zone_type_cells_that_differ": (len(diff), 0),
    }
    return {k: {"actual": a, "expected": e, "ok": a == e} for k, (a, e) in checks.items()}


def cents(x) -> Decimal:
    """Money as Flink casts it to DECIMAL(12, 2): half up, from the double's shortest decimal form."""
    return Decimal(repr(float(x))).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def expected_silver(log: pd.DataFrame) -> pd.DataFrame:
    """Windows the stream must produce: valid first copies, minus the events injected beyond the lateness limit."""
    ev = expected_bronze(log)
    ev = ev[ev["late_bucket"] != "beyond"].copy()
    ev["window_start"] = ev["event_time"].dt.floor("5min")
    ev["amount"] = [
        cents(a) if t == "TRIP_ENDED" else Decimal(0) for a, t in zip(ev["total_amount"], ev["event_type"], strict=True)
    ]
    g = ev.groupby(["zone_id", "window_start"])
    return pd.DataFrame({
        "pickups": g["event_type"].apply(lambda s: int((s == "TRIP_STARTED").sum())),
        "dropoffs": g["event_type"].apply(lambda s: int((s == "TRIP_ENDED").sum())),
        "revenue": g["amount"].sum(),
    })  # fmt: skip


def silver() -> dict:
    m = json.loads((REPLAY / "manifest.json").read_text())
    log = pd.read_parquet(REPLAY / "events.parquet")
    exp = expected_silver(log)
    rows = trino("SELECT zone_id, window_start, pickups, dropoffs, revenue FROM silver.zone_demand_5m")
    act = pd.DataFrame(rows, columns=["zone_id", "window_start", "pickups", "dropoffs", "revenue"])
    act["window_start"] = pd.to_datetime(act["window_start"])
    act = act.set_index(["zone_id", "window_start"])
    both = exp.add_suffix("_exp").join(act.add_suffix("_act"), how="outer")
    differ = both[
        (both["pickups_exp"].fillna(0) != both["pickups_act"].fillna(0))
        | (both["dropoffs_exp"].fillna(0) != both["dropoffs_act"].fillna(0))
        | (both["revenue_exp"].fillna(Decimal(0)) != both["revenue_act"].fillna(Decimal(0)))
    ]
    late_ids = {r[0] for r in trino("SELECT event_id FROM silver.late_events")}
    late_exp = set(expected_bronze(log).query("late_bucket == 'beyond'")["event_id"])
    reconcile = trino((Path(__file__).resolve().parents[2] / "trino" / "reconcile.sql").read_text())
    checks = {
        "silver_windows": (len(act), len(exp)),
        "silver_cells_that_differ_from_ground_truth": (len(differ), 0),
        "late_events": (len(late_ids), m["late_beyond"]),
        "late_events_are_exactly_the_injected_ones": (late_ids == late_exp, True),
        "reconciliation_bronze_minus_late_vs_silver": (len(reconcile), 0),
    }
    return {k: {"actual": a, "expected": e, "ok": a == e} for k, (a, e) in checks.items()}


def main() -> None:
    a = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    a.add_argument("layer", choices=["bronze", "silver"])
    args = a.parse_args()
    result = bronze() if args.layer == "bronze" else silver()
    print(json.dumps(result, indent=2, default=str))
    sys.exit(0 if all(v["ok"] for v in result.values()) else 1)


if __name__ == "__main__":
    main()
