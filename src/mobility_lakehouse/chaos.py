"""Chaos test: crash the TaskManager twice and restart the job from a savepoint while events are still arriving.

    python -m mobility_lakehouse.chaos [--crashes 2] [--rate 8000]

Steps: reset the tables, topics and consumer groups; start the ingest and scoring jobs; send the replay at a fixed rate
(about three minutes), so the stream is still flowing during every fault; kill the TaskManager container with
SIGKILL from outside (inside, the JVM is PID 1 and ignores SIGKILL) and start it again, as an orchestrator would;
then stop the job with a savepoint and resume from it. The test passes only if every crash forced a restore from a
checkpoint, the savepoint was taken while the producer was still sending, and bronze still holds every valid
event exactly once. The scoring job runs through the same crashes; `python -m mobility_lakehouse.anomaly evaluate`
checks its output afterwards. The timeline and the checks go to data/chaos_report.json.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time

from mobility_lakehouse.flink import COMPOSE, _rest, ddl, jobs, stop, submit, trino
from mobility_lakehouse.produce import DATA
from mobility_lakehouse.verify import bronze, silver

PIPELINE = "ingest-trip-events"
SCORING = "score-zone-demand"
TOPICS = (("mobility.trip-events.v1", "4"), ("mobility.trip-events.dlq", "1"), ("mobility.zone-windows.v1", "1"),
          ("mobility.zone-alerts.v1", "1"))  # fmt: skip


def _sh(*args: str) -> str:
    return subprocess.run([*COMPOSE, *args], check=True, capture_output=True, text=True).stdout


def running_job(name: str = PIPELINE) -> str | None:
    return next((j["jid"] for j in jobs() if j["name"] == name and j["state"] in ("RUNNING", "RESTARTING")), None)


def reset() -> None:
    for name in (PIPELINE, SCORING):
        jid = running_job(name)
        if jid:
            _rest("PATCH", f"/jobs/{jid}?mode=cancel")
            time.sleep(5)
    trino(
        "DROP TABLE IF EXISTS bronze.trip_events; DROP TABLE IF EXISTS bronze.trip_events_rejected; "
        "DROP TABLE IF EXISTS silver.zone_demand_5m; DROP TABLE IF EXISTS silver.late_events; "
        "DROP TABLE IF EXISTS gold.zone_demand_1h"
    )
    ddl()
    for topic, partitions in TOPICS:
        subprocess.run([*COMPOSE, "exec", "-T", "redpanda", "rpk", "topic", "delete", topic], capture_output=True)
        _sh("exec", "-T", "redpanda", "rpk", "topic", "create", topic, "-p", partitions)
    for group in ("flink-ingest", "flink-score"):
        subprocess.run([*COMPOSE, "exec", "-T", "redpanda", "rpk", "group", "delete", group], capture_output=True)


def crash_taskmanager() -> None:
    """SIGKILL the TaskManager container from outside, then start it again as an orchestrator would.

    Inside the container the JVM is PID 1, and the kernel ignores SIGKILL sent to PID 1 from its own namespace:
    an earlier version of this test "killed" it that way and nothing happened."""
    cid = _sh("ps", "-q", "taskmanager").strip()
    subprocess.run(["docker", "kill", "--signal", "KILL", cid], check=True, capture_output=True)
    _sh("start", "taskmanager")


def restores(jid: str) -> int:
    return int(_rest("GET", f"/jobs/{jid}/checkpoints")["counts"]["restored"])


def completed(jid: str) -> int:
    return int(_rest("GET", f"/jobs/{jid}/checkpoints")["counts"]["completed"])


def wait_for_checkpoint(jid: str, after: int, timeout: int = 600) -> int:
    """A crash only tests recovery if a checkpoint completed since the job last (re)started: wait for one."""
    end = time.time() + timeout
    while time.time() < end:
        n = completed(jid)
        if n > after:
            return n
        time.sleep(2)
    raise TimeoutError("no checkpoint completed before the planned crash")


def wait_for_restore(jid: str, before: int, timeout: int = 600) -> int:
    end = time.time() + timeout
    while time.time() < end:
        try:
            n = restores(jid)
            if n > before:
                return n
        except Exception:  # noqa: BLE001 (the job is recovering; its endpoints may not answer yet)
            pass
        time.sleep(3)
    raise TimeoutError("the job did not restore from a checkpoint after the crash")


def wait_until_settled(expected: int, timeout: int = 1800) -> int:
    end, last = time.time() + timeout, -1
    while time.time() < end:
        n = trino("SELECT count(*) FROM bronze.trip_events")[0][0]
        if n == last and n >= expected * 0.99:
            return n
        last = n
        time.sleep(60)
    raise TimeoutError("bronze did not settle")


def wait_until_gold_settled(timeout: int = 900) -> int:
    end, last = time.time() + timeout, -1
    while time.time() < end:
        n = trino("SELECT count(*) FROM gold.zone_demand_1h")[0][0]
        if n == last and n > 0:
            return n
        last = n
        time.sleep(60)
    raise TimeoutError("gold did not settle")


def main() -> None:
    a = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    a.add_argument("--crashes", type=int, default=2)
    a.add_argument("--rate", type=float, default=8000, help="messages per second sent during the test")
    args = a.parse_args()
    manifest = json.loads((DATA / "replay" / "manifest.json").read_text())
    duration = manifest["sent"] / args.rate
    gap = duration / (args.crashes + 2)  # crashes, then the savepoint, all while the producer is still sending
    timeline = []
    log = lambda event, **kw: timeline.append({"t": time.strftime("%H:%M:%S"), "event": event, **kw})  # noqa: E731

    reset()
    log("reset", detail="tables, topics and consumer groups recreated")
    submit("10_ingest")
    jid = running_job()
    log("job started", job=jid)
    submit("20_score")
    log("scoring job started", job=running_job(SCORING))
    producer = subprocess.Popen([sys.executable, "-m", "mobility_lakehouse.produce", "send", "--rate", str(args.rate)],
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)  # fmt: skip
    log("producer started", rate_per_second=args.rate, expected_seconds=round(duration))
    floor = 0  # completed checkpoints when the job last (re)started
    for i in range(args.crashes):
        time.sleep(gap)
        ckpts = wait_for_checkpoint(jid, floor)
        before = restores(jid)
        crash_taskmanager()
        log("taskmanager container killed (SIGKILL) and started again", crash=i + 1)
        after = wait_for_restore(jid, before)
        floor = completed(jid)
        log("job restored from its last checkpoint", restores=after, checkpoints_before_crash=ckpts)
    time.sleep(gap)
    path, sending_at_savepoint = None, None
    for attempt in range(10):  # a savepoint needs every task running again after the last crash
        try:
            sending_at_savepoint = producer.poll() is None
            path = stop(PIPELINE)
            break
        except RuntimeError as e:
            log("savepoint attempt failed, retrying", attempt=attempt + 1, reason=str(e)[:120])
            time.sleep(10)
    if path is None:
        raise RuntimeError("could not take a savepoint")
    log("stopped with savepoint", savepoint=path, producer_still_sending=sending_at_savepoint)
    submit("10_ingest", from_savepoint=True)
    log("resumed from savepoint", job=running_job())
    out, _ = producer.communicate()
    log("producer finished", output=out.strip().splitlines()[-1] if out.strip() else "")
    rows = wait_until_settled(manifest["expected_bronze"])
    total_restores = restores(jid)
    log("bronze settled", rows=rows)
    log("gold settled", rows=wait_until_gold_settled())
    checks = bronze() | silver()
    checks["every_crash_forced_a_restore"] = {"actual": total_restores, "expected": f">= {args.crashes}",
                                             "ok": total_restores >= args.crashes}  # fmt: skip
    checks["savepoint_taken_mid_stream"] = {"actual": sending_at_savepoint, "expected": True,
                                           "ok": sending_at_savepoint is True}  # fmt: skip
    report = {"timeline": timeline, "checks": checks, "ok": all(c["ok"] for c in checks.values())}
    (DATA / "chaos_report.json").write_text(json.dumps(report, indent=2, default=str) + "\n")
    print(json.dumps(report, indent=2, default=str))
    sys.exit(0 if report["ok"] else 1)


if __name__ == "__main__":
    main()
