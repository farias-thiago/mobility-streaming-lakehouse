"""Clean TLC trips → events → injected stream: the ground truth every downstream check relies on."""

import numpy as np
import pandas as pd
import pytest

from mobility_lakehouse.events import clean, to_events
from mobility_lakehouse.inject import Faults, inject


def raw_trips(n: int = 6000, seed: int = 1) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    pickup = pd.Timestamp("2026-09-01") + pd.to_timedelta(rng.integers(0, 3 * 86400, n), unit="s")
    return pd.DataFrame(
        {
            "VendorID": rng.integers(1, 3, n),
            "tpep_pickup_datetime": pickup,
            "tpep_dropoff_datetime": pickup + pd.to_timedelta(rng.integers(60, 3600, n), unit="s"),
            "passenger_count": rng.integers(1, 5, n).astype(float),
            "trip_distance": rng.uniform(0.3, 12, n),
            "PULocationID": rng.choice([132, 138, 161, 236, 237], n),  # few zones → busy zone-hours
            "DOLocationID": rng.integers(1, 264, n),
            "payment_type": rng.integers(1, 3, n),
            "fare_amount": rng.uniform(5, 60, n),
            "total_amount": rng.uniform(8, 80, n),
        }
    )


def test_clean_counts_each_bad_trip_once():
    raw = raw_trips(200)
    raw.loc[0, "fare_amount"] = -5  # refund
    raw.loc[1, "tpep_dropoff_datetime"] = raw.loc[1, "tpep_pickup_datetime"]  # zero length
    raw.loc[2, "tpep_pickup_datetime"] = pd.Timestamp("2026-08-31 23:00")  # previous month
    raw.loc[2, "fare_amount"] = -1  # also negative: counted only under its first rule
    raw.loc[3, "PULocationID"] = 300
    trips, removed = clean(raw, "2026-09")
    assert removed["negative_amount"] == 1
    assert removed["not_positive_duration"] == 1
    assert removed["outside_month"] == 1
    assert removed["zone_out_of_range"] == 1
    assert len(trips) == 196 and sum(removed.values()) == 4
    assert trips["trip_id"].is_unique


def test_two_events_per_trip_with_deterministic_ids():
    trips, _ = clean(raw_trips(50), "2026-09")
    events = to_events(trips)
    assert len(events) == 100 and events["event_id"].is_unique
    assert set(events["event_type"]) == {"TRIP_STARTED", "TRIP_ENDED"}
    assert (to_events(trips)["event_id"] == events["event_id"]).all()
    ended = events[events["event_type"] == "TRIP_ENDED"]
    assert ended["fare_amount"].notna().all()


@pytest.fixture(scope="module")
def injected():
    trips, _ = clean(raw_trips(), "2026-09")
    events = to_events(trips)
    faults = Faults(spikes=3, drops=3, min_zone_hour_pickups=20)
    log, manifest = inject(events, faults)
    return events, log, manifest, faults


def test_injection_is_reproducible(injected):
    events, log, manifest, faults = injected
    log2, manifest2 = inject(events, faults)
    assert manifest2 == manifest
    assert (log2["event_id"] == log["event_id"]).all()


def test_manifest_matches_the_log(injected):
    _, log, m, _ = injected
    first = ~log["is_duplicate"]
    assert m["sent"] == len(log) == m["unique_events"] + m["duplicates"]
    assert m["expected_bronze"] == m["unique_events"] - m["invalid"]
    assert log.loc[first, "event_id"].is_unique
    assert log.loc[log["is_duplicate"], "event_id"].isin(log.loc[first, "event_id"]).all()
    assert log.loc[log["is_duplicate"], "invalid_rule"].isna().all()  # DLQ count stays exact
    assert sum(m["invalid_by_rule"].values()) == m["invalid"]


def test_invalid_events_break_exactly_one_contract_rule(injected):
    _, log, _, _ = injected
    bad = log[log["invalid_rule"].notna()]
    zone = bad["invalid_rule"] == "zone_in_range"
    assert (bad.loc[zone, "zone_id"] == 999).all()
    fare = bad[~zone]
    assert ((fare["event_type"] == "TRIP_ENDED") & (fare["fare_amount"] < 0)).all()
    assert log.loc[log["invalid_rule"].isna(), "zone_id"].between(1, 265).all()


def test_late_buckets_stay_away_from_the_one_hour_limit(injected):
    _, log, m, faults = injected
    within = log.loc[log["late_bucket"] == "within", "delay_s"]
    beyond = log.loc[log["late_bucket"] == "beyond", "delay_s"]
    assert within.max() <= 50 * 60 + 120 and beyond.min() >= 75 * 60
    assert m["late_within"] > 0 and m["late_beyond"] > 0
    assert log.loc[log["late_bucket"] == "none", "delay_s"].max() <= faults.jitter_seconds + 120


def test_late_events_are_followed_by_regular_traffic(injected):
    # a stream judges lateness from later arrivals: past the end of a replay block it cannot, so no late event there
    _, log, _, faults = injected
    order = log["event_time"].sort_values()
    block = (order.diff() > pd.Timedelta(minutes=faults.block_gap_minutes)).cumsum()
    block_end = order.groupby(block).transform("max").reindex(log.index)
    late = log["late_bucket"] != "none"
    margin = pd.Timedelta(minutes=faults.tail_margin_minutes)
    assert late.any()
    assert (log.loc[late, "send_at"] + margin <= block_end[late]).all()


def test_stream_is_sorted_by_send_time_and_out_of_order_in_event_time(injected):
    _, log, _, _ = injected
    assert log["send_at"].is_monotonic_increasing
    assert not log["event_time"].is_monotonic_increasing


def _zone_hour(df: pd.DataFrame, zone: int, hour: pd.Timestamp) -> int:
    return int(((df["zone_id"] == zone) & (df["event_time"].dt.floor("h") == hour)).sum())


def test_anomalies_change_their_zone_hour_by_the_recorded_delta(injected):
    events, log, m, _ = injected
    starts = lambda df: df[df["event_type"] == "TRIP_STARTED"]  # noqa: E731
    first = log[~log["is_duplicate"]]
    for a in m["anomalies"]:
        hour = pd.Timestamp(a["hour"])
        before = _zone_hour(starts(events), a["zone_id"], hour)
        after = _zone_hour(starts(first), a["zone_id"], hour)
        assert before == a["base_pickups"]
        assert after - before == a["delta"]
    kinds = {a["kind"] for a in m["anomalies"]}
    assert kinds == {"spike", "drop"}


def test_avro_record_has_epoch_millis_and_nulls():
    from mobility_lakehouse.produce import record

    row = {
        "event_id": "e1",
        "trip_id": "t1",
        "event_type": "TRIP_STARTED",
        "event_time": pd.Timestamp("2026-09-01 00:00:01.5"),
        "zone_id": np.int32(132),
        "vendor_id": pd.NA,
        "passenger_count": 2,
        "trip_distance_miles": float("nan"),
        "fare_amount": None,
        "total_amount": np.nan,
        "payment_type": np.int64(1),
    }
    out = record(row)
    assert out["event_time"] == 1_788_220_801_500
    assert out["vendor_id"] is None and out["trip_distance_miles"] is None and out["total_amount"] is None
    assert out["zone_id"] == 132 and type(out["zone_id"]) is int and out["payment_type"] == 1
