"""Load test: how many events per second the pipeline sustains, and how fresh the data is at each load.

    python -m mobility_lakehouse.loadtest [--rates 5000 10000 20000 40000] [--seconds 45]

Each step starts clean (tables, topics, consumer groups and both Flink jobs), sends a fresh slice of the replay at a
fixed rate, waits until bronze holds every valid event, then measures:
- freshness: when each event became queryable in Iceberg (the commit time of the snapshot that added its file)
  minus when Kafka received it, at p50/p95/p99; the contract promises 99% within 2 minutes;
- processing latency: Flink's processing time minus the Kafka time (no commit wait), p95;
- throughput: events per second read by the ingest job's source while it was catching up (from Prometheus), and
  the peak consumer lag. A rate the pipeline cannot sustain shows up as a lag that keeps growing and a freshness
  that grows with it.
The result goes to data/loadtest.json.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
import urllib.parse
import urllib.request

from mobility_lakehouse.chaos import SCORING, reset, running_job
from mobility_lakehouse.flink import submit, trino
from mobility_lakehouse.produce import DATA

PROMETHEUS = "http://localhost:9090"
REPLAY_MESSAGES = json.loads((DATA / "replay" / "manifest.json").read_text())["sent"]
# Prometheus labels replace '-' and ' ' with '_'
INGEST = 'job_name="ingest_trip_events",operator_name=~"Source.*"'
SOURCE_RATE = f"sum(flink_taskmanager_job_task_operator_numRecordsOutPerSecond{{{INGEST}}})"
LAG = f"sum(flink_taskmanager_job_task_operator_pendingRecords{{{INGEST}}})"
CPU = "max(flink_taskmanager_Status_JVM_CPU_Load)"
STATE = 'max(flink_jobmanager_job_lastCheckpointSize{job_name="ingest_trip_events"})'


def prom_range(query: str, start: float, end: float, step: int = 5) -> list[float]:
    params = urllib.parse.urlencode({"query": query, "start": start, "end": end, "step": step})
    with urllib.request.urlopen(f"{PROMETHEUS}/api/v1/query_range?{params}") as r:
        result = json.load(r)["data"]["result"]
    return [float(v) for _, v in result[0]["values"]] if result else []


FRESHNESS = """
WITH files AS (
  SELECT e.data_file.file_path AS path, s.committed_at
  FROM bronze."trip_events$entries" e JOIN bronze."trip_events$snapshots" s ON e.snapshot_id = s.snapshot_id
)
SELECT approx_percentile(to_unixtime(f.committed_at) - to_unixtime(with_timezone(b.kafka_timestamp, 'UTC')),
                         ARRAY[0.5, 0.95, 0.99]),
       approx_percentile(to_unixtime(b.processed_at) - to_unixtime(b.kafka_timestamp), 0.95),
       count(*)
FROM bronze.trip_events b JOIN files f ON b."$path" = f.path
"""


def wait_for_bronze(expected: int, timeout: int = 900) -> int:
    """Wait for every valid event of the slice; commits come every checkpoint (30 s), so never judge by a pause."""
    end = time.time() + timeout
    while time.time() < end:
        n = trino("SELECT count(*) FROM bronze.trip_events")[0][0]
        if n >= expected:
            return n
        time.sleep(10)
    raise TimeoutError(f"bronze holds {n:,} of {expected:,} events")


def step(rate: int, seconds: int) -> dict:
    reset()
    submit("10_ingest")
    submit("20_score")
    assert running_job() and running_job(SCORING), "both jobs must be running"
    messages = min(rate * seconds, REPLAY_MESSAGES)
    started = time.time()
    out = subprocess.run([sys.executable, "-m", "mobility_lakehouse.produce", "send", "--rate", str(rate),
                          "--limit", str(messages)], capture_output=True, text=True, check=True)  # fmt: skip
    sent_seconds = time.time() - started
    expected = expected_bronze(messages)
    rows = wait_for_bronze(expected)
    drained = time.time()
    (p50, p95, p99), proc95, joined = trino(FRESHNESS)[0]
    rates = prom_range(SOURCE_RATE, started, drained)
    lags = prom_range(LAG, started, drained)
    cpu = prom_range(CPU, started, drained)
    state = prom_range(STATE, started, drained)
    return {
        "target_rate": rate, "messages": messages, "send_seconds": round(sent_seconds, 1),
        "achieved_send_rate": round(messages / sent_seconds), "bronze_rows": rows, "expected_bronze": expected,
        "freshness_p50_s": round(p50, 1), "freshness_p95_s": round(p95, 1), "freshness_p99_s": round(p99, 1),
        "processing_p95_s": round(proc95, 2), "rows_timed": joined,
        "source_rate_peak": round(max(rates, default=0)), "lag_peak": round(max(lags, default=0)),
        "taskmanager_cpu_peak": round(max(cpu, default=0), 2),
        "checkpoint_mb_last": round(state[-1] / 2**20, 1) if state else None,
        "producer": out.stdout.strip().splitlines()[-1],
    }  # fmt: skip


def expected_bronze(messages: int) -> int:
    """Valid first copies among the first `messages` of the replay: what bronze must hold for that slice."""
    import pandas as pd  # noqa: PLC0415

    log = pd.read_parquet(DATA / "replay" / "events.parquet", columns=["is_duplicate", "invalid_rule"]).head(messages)
    return int((~log["is_duplicate"] & log["invalid_rule"].isna()).sum())


def main() -> None:
    a = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    a.add_argument("--rates", type=int, nargs="+", default=[5000, 10000, 20000, 40000])
    a.add_argument("--seconds", type=int, default=45, help="seconds of sending per step (capped by the replay)")
    args = a.parse_args()
    results = []
    for rate in args.rates:
        results.append(step(rate, args.seconds))
        print(json.dumps(results[-1]), flush=True)
    (DATA / "loadtest.json").write_text(json.dumps(results, indent=2) + "\n")


if __name__ == "__main__":
    main()
