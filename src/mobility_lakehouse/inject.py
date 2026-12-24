"""Turn clean events into the stream we replay, with known faults: the event log plus its ground-truth manifest.

Every fault is seeded and labelled, so each downstream number can be checked exactly:
- demand anomalies: extra pickups (spikes) or missing pickups (drops) in chosen zone-hours;
- contract violations: an impossible zone or a negative fare (must end in the dead-letter topic);
- late events: sent minutes to hours after their event time, in two buckets far from the 1 h lateness limit;
- duplicates: the same event sent twice (must be deduplicated on event_id);
- light jitter on everything else, so the stream is naturally out of order.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass

import numpy as np
import pandas as pd

from mobility_lakehouse.events import event_id


@dataclass(frozen=True)
class Faults:
    seed: int = 7
    duplicate_rate: float = 0.01
    late_rate: float = 0.02
    late_beyond_share: float = 0.3  # of late events, the share sent after the allowed lateness
    within_minutes: tuple[int, int] = (3, 50)  # allowed lateness is 60 min: stay well inside...
    beyond_minutes: tuple[int, int] = (75, 180)  # ...or well outside, so no event sits on the boundary
    invalid_rate: float = 0.001
    jitter_seconds: int = 20
    spikes: int = 12
    spike_factor: float = 2.0  # extra pickups = factor × the zone-hour's own pickups
    drops: int = 12
    drop_share: float = 0.8
    min_zone_hour_pickups: int = 40  # anomalies only where a zone-hour has enough pickups to judge
    block_gap_minutes: int = 60  # a gap this long in event time ends a replay block (e.g. day 3 → next month)
    tail_margin_minutes: int = 10  # regular traffic must keep flowing this long after a late event is sent


def _choose_zone_hours(starts: pd.DataFrame, n: int, rng, exclude: set, min_pickups: int) -> pd.DataFrame:
    counts = (
        starts.assign(hour=starts["event_time"].dt.floor("h")).groupby(["zone_id", "hour"]).size().rename("pickups")
    )
    pool = counts[counts >= min_pickups].reset_index()
    pool = pool[~pool.apply(lambda r: (r["zone_id"], r["hour"]) in exclude, axis=1)]
    # one anomaly per zone keeps them independent of each other
    pool = pool.sample(frac=1, random_state=rng).drop_duplicates("zone_id")
    return pool.head(n).reset_index(drop=True)


def inject(events: pd.DataFrame, faults: Faults = Faults()) -> tuple[pd.DataFrame, dict]:
    rng = np.random.default_rng(faults.seed)
    log = events.copy()
    log["anomaly_id"] = pd.NA
    starts = log[log["event_type"] == "TRIP_STARTED"]

    # 1. demand anomalies
    spikes = _choose_zone_hours(starts, faults.spikes, rng, set(), faults.min_zone_hour_pickups)
    taken = set(zip(spikes["zone_id"], spikes["hour"], strict=True))
    drops = _choose_zone_hours(starts, faults.drops, rng, taken, faults.min_zone_hour_pickups)
    anomalies, extra = [], []
    for i, r in spikes.iterrows():
        aid, n = f"spike-{i:02d}", int(round(r["pickups"] * faults.spike_factor))
        times = r["hour"] + pd.to_timedelta(np.sort(rng.integers(0, 3600, n)), unit="s")
        trip_ids = [f"{aid}-{k:05d}" for k in range(n)]
        extra.append(
            pd.DataFrame(
                {
                    "event_id": [event_id(t, "TRIP_STARTED") for t in trip_ids],
                    "trip_id": trip_ids,
                    "event_type": "TRIP_STARTED",
                    "event_time": times,
                    "zone_id": np.int32(r["zone_id"]),
                    "anomaly_id": aid,
                }
            )
        )
        anomalies.append({"anomaly_id": aid, "kind": "spike", "zone_id": int(r["zone_id"]), "hour": r["hour"],
                          "base_pickups": int(r["pickups"]), "delta": n})  # fmt: skip
    for i, r in drops.iterrows():
        aid = f"drop-{i:02d}"
        in_window = (
            (log["event_type"] == "TRIP_STARTED")
            & (log["zone_id"] == r["zone_id"])
            & (log["event_time"].dt.floor("h") == r["hour"])
        )
        idx = log.index[in_window]
        removed = rng.choice(idx, size=int(round(len(idx) * faults.drop_share)), replace=False)
        log = log.drop(index=removed)
        anomalies.append({"anomaly_id": aid, "kind": "drop", "zone_id": int(r["zone_id"]), "hour": r["hour"],
                          "base_pickups": int(r["pickups"]), "delta": -len(removed)})  # fmt: skip
    log = pd.concat([log, *extra], ignore_index=True)

    # 2. contract violations (never on anomaly events, so the anomaly sizes stay exact)
    log["invalid_rule"] = pd.NA
    candidates = log.index[log["anomaly_id"].isna()]
    bad = rng.choice(candidates, size=int(round(len(log) * faults.invalid_rate)), replace=False)
    half = len(bad) // 2
    zone_bad, fare_bad = bad[:half], bad[half:]
    log.loc[zone_bad, "zone_id"] = 999
    log.loc[zone_bad, "invalid_rule"] = "zone_in_range"
    ended = log.loc[fare_bad, "event_type"] == "TRIP_ENDED"
    fare_bad_ended = fare_bad[ended.to_numpy()]
    log.loc[fare_bad_ended, "fare_amount"] = -log.loc[fare_bad_ended, "fare_amount"].abs() - 1
    log.loc[fare_bad_ended, "invalid_rule"] = "fare_not_negative"
    zone_from_fare = fare_bad[~ended.to_numpy()]  # a start has no fare: break its zone instead
    log.loc[zone_from_fare, "zone_id"] = 999
    log.loc[zone_from_fare, "invalid_rule"] = "zone_in_range"

    # 3. send time: jitter for everyone, then late buckets
    log["delay_s"] = rng.integers(0, faults.jitter_seconds + 1, len(log))
    log["late_bucket"] = "none"
    valid = log.index[log["invalid_rule"].isna()]
    # A stream only knows an event is late from the events that arrive after it. Past the end of a replay block
    # nothing arrives, so a late event there could never be seen as late: keep late events where traffic follows.
    order = log["event_time"].sort_values()
    block = (order.diff() > pd.Timedelta(minutes=faults.block_gap_minutes)).cumsum()
    block_end = order.groupby(block).transform("max").reindex(log.index)
    tail = pd.Timedelta(minutes=faults.beyond_minutes[1] + faults.tail_margin_minutes)
    eligible = valid[(log.loc[valid, "event_time"] + tail <= block_end.loc[valid]).to_numpy()]
    late = rng.choice(eligible, size=int(round(len(valid) * faults.late_rate)), replace=False)
    n_beyond = int(round(len(late) * faults.late_beyond_share))
    beyond, within = late[:n_beyond], late[n_beyond:]
    lo, hi = faults.within_minutes
    log.loc[within, "delay_s"] = rng.integers(lo * 60, hi * 60 + 1, len(within))
    log.loc[within, "late_bucket"] = "within"
    lo, hi = faults.beyond_minutes
    log.loc[beyond, "delay_s"] = rng.integers(lo * 60, hi * 60 + 1, len(beyond))
    log.loc[beyond, "late_bucket"] = "beyond"

    # 4. duplicates: a second copy shortly after the first (valid events only, so the dead-letter count stays exact)
    log["is_duplicate"] = False
    valid = log.index[log["invalid_rule"].isna()]
    dup_src = rng.choice(valid, size=int(round(len(log) * faults.duplicate_rate)), replace=False)
    dups = log.loc[dup_src].copy()
    dups["delay_s"] = dups["delay_s"] + rng.integers(1, 121, len(dups))
    dups["is_duplicate"] = True
    log = pd.concat([log, dups], ignore_index=True)

    log["send_at"] = log["event_time"] + pd.to_timedelta(log["delay_s"], unit="s")
    log = log.sort_values(["send_at", "event_id", "is_duplicate"], ignore_index=True)
    log.insert(0, "seq", np.arange(len(log), dtype="int64"))

    first = ~log["is_duplicate"]
    unique_valid = first & log["invalid_rule"].isna()
    manifest = {
        "faults": asdict(faults),
        "sent": int(len(log)),
        "unique_events": int(first.sum()),
        "duplicates": int(log["is_duplicate"].sum()),
        "invalid": int((first & log["invalid_rule"].notna()).sum()),
        "invalid_by_rule": log[first & log["invalid_rule"].notna()]["invalid_rule"].value_counts().to_dict(),
        "late_within": int((first & (log["late_bucket"] == "within")).sum()),
        "late_beyond": int((first & (log["late_bucket"] == "beyond")).sum()),
        "expected_bronze": int(unique_valid.sum()),
        "anomalies": [a | {"hour": a["hour"].isoformat()} for a in anomalies],
    }
    return log, manifest
