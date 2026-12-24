"""Check the lakehouse against the replay's ground truth (data/replay/manifest.json and events.parquet).

    python -m mobility_lakehouse.verify bronze

Bronze must hold every valid event exactly once, and the rejected table exactly the injected contract breaks.
The per zone × event type comparison catches the wrong events arriving even when the totals happen to match.
"""

from __future__ import annotations

import argparse
import json
import sys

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


def main() -> None:
    a = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    a.add_argument("layer", choices=["bronze"])
    args = a.parse_args()
    result = bronze() if args.layer == "bronze" else {}
    print(json.dumps(result, indent=2, default=str))
    sys.exit(0 if all(v["ok"] for v in result.values()) else 1)


if __name__ == "__main__":
    main()
