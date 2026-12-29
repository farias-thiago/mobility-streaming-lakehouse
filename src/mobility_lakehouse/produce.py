"""Prepare the replay (TLC → events → faults) and send it to Redpanda as Avro, in send-time order.

    python -m mobility_lakehouse.produce prepare --months 2026-09 2026-10 [--days 3]
    python -m mobility_lakehouse.produce send [--speed 3600] [--limit N]

`prepare` writes data/replay/events.parquet (every message we will send, with its fault labels) and
data/replay/manifest.json (the counts every downstream check compares against).
"""

from __future__ import annotations

import argparse
import json
import time
from pathlib import Path

import pandas as pd

from mobility_lakehouse.events import clean, download, to_events
from mobility_lakehouse.inject import Faults, inject

ROOT = Path(__file__).resolve().parents[2]
DATA = ROOT / "data"
REPLAY = DATA / "replay"
CONTRACTS = ROOT / "contracts"
TOPIC = "mobility.trip-events.v1"
FIELDS = [
    "event_id",
    "trip_id",
    "event_type",
    "event_time",
    "zone_id",
    "vendor_id",
    "passenger_count",
    "trip_distance_miles",
    "fare_amount",
    "total_amount",
    "payment_type",
]


def prepare(months: list[str], days: int | None, faults: Faults) -> dict:
    trips, removed = [], {}
    for month in months:
        raw = pd.read_parquet(download(month, DATA / "tlc"))
        t, r = clean(raw, month)
        if days:
            t = t[t["pickup_at"] < pd.Timestamp(f"{month}-01") + pd.Timedelta(days=days)]
        trips.append(t)
        removed[month] = r | {"source_rows": len(raw), "kept": len(t)}
    events = to_events(pd.concat(trips, ignore_index=True))
    log, manifest = inject(events, faults)
    manifest = {"months": months, "days": days, "cleaning": removed} | manifest
    REPLAY.mkdir(parents=True, exist_ok=True)
    log.to_parquet(REPLAY / "events.parquet", index=False)
    (REPLAY / "manifest.json").write_text(json.dumps(manifest, indent=2, default=str) + "\n")
    return manifest


def record(row: dict) -> dict:
    """Parquet row → Avro record: timestamps to epoch millis, pandas NA/NaN to None."""
    out = {}
    for f in FIELDS:
        v = row[f]
        if f == "event_time":
            v = int(pd.Timestamp(v).value // 1_000_000)
        elif v is None or (isinstance(v, float) and v != v) or v is pd.NA:
            v = None
        elif f in {"zone_id", "vendor_id", "passenger_count", "payment_type"}:
            v = int(v)
        out[f] = v
    return out


def send(
    bootstrap: str, registry: str, speed: float, limit: int | None, rate: float = 0, shard: tuple[int, int] = (0, 1)
) -> int:
    """Send the replay in send-time order. `speed` paces by event time; `rate` caps messages per second instead
    (the chaos test uses it so the stream is still flowing when the TaskManager is killed). `shard` (i, n) sends
    every n-th message starting at i, so n processes can share the replay when one Python process is too slow."""
    from confluent_kafka import SerializingProducer  # noqa: PLC0415 (only needed to send)
    from confluent_kafka.schema_registry import SchemaRegistryClient  # noqa: PLC0415
    from confluent_kafka.schema_registry.avro import AvroSerializer  # noqa: PLC0415
    from confluent_kafka.serialization import StringSerializer  # noqa: PLC0415

    log = pd.read_parquet(REPLAY / "events.parquet")
    if limit:
        log = log.head(limit)
    log = log.iloc[shard[0] :: shard[1]]
    serializer = AvroSerializer(SchemaRegistryClient({"url": registry}), (CONTRACTS / "trip_event.avsc").read_text())
    producer = SerializingProducer(
        {
            "bootstrap.servers": bootstrap,
            "enable.idempotence": True,
            "linger.ms": 20,
            "key.serializer": StringSerializer(),
            "value.serializer": serializer,
        }
    )
    start_wall = time.monotonic()
    start_event = log["send_at"].iloc[0]
    for i, row in enumerate(log.to_dict("records")):
        if rate and i % 1000 == 0:
            ahead = i / rate - (time.monotonic() - start_wall)
            if ahead > 0:
                time.sleep(ahead)
        elif speed:  # replay pacing: one wall second covers `speed` seconds of event time
            due = (row["send_at"] - start_event).total_seconds() / speed
            lag = due - (time.monotonic() - start_wall)
            if lag > 0:
                time.sleep(lag)
        producer.produce(TOPIC, key=str(row["zone_id"]), value=record(row))
        if i % 10_000 == 0:
            producer.poll(0)
    producer.flush()
    return len(log)


def main() -> None:
    a = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = a.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("prepare")
    p.add_argument("--months", nargs="+", default=["2026-09", "2026-10"])
    p.add_argument("--days", type=int, help="only the first N days of each month (quick runs)")
    p.add_argument("--seed", type=int, default=Faults.seed)
    s = sub.add_parser("send")
    s.add_argument("--bootstrap", default="localhost:19092")
    s.add_argument("--registry", default="http://localhost:18081")
    s.add_argument("--speed", type=float, default=0, help="event-time seconds per wall second; 0 = as fast as possible")
    s.add_argument("--limit", type=int)
    s.add_argument("--rate", type=float, default=0, help="messages per second; 0 = no cap")
    s.add_argument("--shard", default="0/1", help="i/n: send every n-th message starting at i")
    args = a.parse_args()
    if args.cmd == "prepare":
        m = prepare(args.months, args.days, Faults(seed=args.seed))
        keys = ["sent", "unique_events", "duplicates", "invalid", "late_within", "late_beyond", "expected_bronze"]
        print(json.dumps({k: m[k] for k in keys} | {"anomalies": len(m["anomalies"])}, indent=2))
    else:
        i, n = (int(x) for x in args.shard.split("/"))
        sent = send(args.bootstrap, args.registry, args.speed, args.limit, args.rate, (i, n))
        print(f"sent {sent:,} messages to {TOPIC}")


if __name__ == "__main__":
    main()
