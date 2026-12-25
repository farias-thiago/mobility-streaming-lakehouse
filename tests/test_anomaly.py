"""The detector, its baselines and the evaluation: small cases where the right answer is known by hand."""

import numpy as np
import pandas as pd
import pytest

from mobility_lakehouse import anomaly as A


def test_slot_key_numbers_days_like_flink():
    ws = pd.Series(pd.to_datetime(["2026-10-04 00:00", "2026-10-05 23:45"]))  # a Sunday, then a Monday
    k = A.slot_key(ws)
    assert k["dow"].tolist() == [1, 2]
    assert k["slot"].tolist() == [0, 95]


def test_history_windows_count_each_pickup_in_four_windows_and_keep_zeros():
    t0 = pd.Timestamp("2026-08-01 00:00")
    pickups = pd.DataFrame(
        {"zone_id": [1, 1, 2], "event_time": [t0, t0 + pd.Timedelta(minutes=50), t0 + pd.Timedelta(hours=2)]}
    )
    w = A.history_windows(pickups).set_index(["zone_id", "window_start"])["pickups"]
    assert w[(1, t0)] == 2  # both pickups fall in [00:00, 01:00)
    assert w[(1, t0 + pd.Timedelta(minutes=15))] == 1
    assert w[(2, t0)] == 0  # a quiet hour is kept as a zero
    # the grid ends at the last pickup: 00:00 sits in one window of it, 00:50 in four, zone 2's 02:00 in one
    assert w.sum() == 6


def _log(rows):
    df = pd.DataFrame(rows, columns=["seq", "event_time", "zone_id"])
    return df.assign(event_time=pd.to_datetime(df["event_time"]), is_duplicate=False, invalid_rule=pd.NA,
                     late_bucket="none", event_type="TRIP_STARTED")  # fmt: skip


def test_stream_windows_skip_windows_the_watermark_already_closed():
    log = _log([(0, "2026-09-01 10:00", 1), (1, "2026-09-01 11:30", 1), (2, "2026-09-01 10:20", 1)])
    w = A.stream_windows(log).set_index(["zone_id", "window_start"])["pickups"]
    ts = pd.Timestamp
    # 10:20 arrives after 11:30 (watermark 11:28): every window holding it ended by 11:15, so it counts nowhere
    assert w[(1, ts("2026-09-01 10:00"))] == 1  # only the 10:00 pickup
    assert (1, ts("2026-09-01 10:15")) not in w.index
    assert w.sum() == 8  # the two on-time pickups, four windows each


def _flat(zone=1, level=1.0, hours=48, median=100.0):
    """A zone whose baseline says 100 per window everywhere, observed at `level` times that."""
    starts = pd.date_range("2026-10-01", periods=hours * 4, freq="15min")
    windows = pd.DataFrame({"zone_id": np.int32(zone), "window_start": starts, "pickups": int(round(median * level))})
    keys = pd.DataFrame([(d, sl) for d in range(1, 8) for sl in range(96)], columns=["dow", "slot"])  # a full week
    base = keys.assign(zone_id=np.int32(zone), model_month="2026-10", median=median, mad=5.0, weeks=13)
    base["sigma"] = np.maximum(1.4826 * base["mad"], np.sqrt(base["median"]))
    return windows, A.with_prev_day(base)


def test_level_absorbs_a_seasonal_shift_but_not_a_one_hour_spike():
    # October ran 22 % above the summer baseline and the first version alerted on 163 such windows (regression test).
    # Here the zone runs 50 % above its baseline: z = 5 everywhere without the level, past the 3.5 threshold
    windows, base = _flat(level=1.5)
    spike_at = windows["window_start"] >= pd.Timestamp("2026-10-02 12:00")
    spike_at &= windows["window_start"] < pd.Timestamp("2026-10-02 13:00")
    windows.loc[spike_at, "pickups"] *= 3
    flags = A.seasonal(windows, base, threshold=3.5)
    after_warmup = flags[flags["window_start"] >= pd.Timestamp("2026-10-02 00:00")]  # level needs 23 h seen
    assert set(after_warmup["kind"]) == {"spike"}
    assert (
        after_warmup["window_start"].between(pd.Timestamp("2026-10-02 12:00"), pd.Timestamp("2026-10-02 12:45")).all()
    )


def test_level_waits_for_most_of_a_day_then_follows_the_zone():
    windows, base = _flat(level=1.5, hours=30)
    scored = A.score_seasonal(windows, base).set_index("window_start")["level"]
    assert (scored[: pd.Timestamp("2026-10-01 22:45")] == 1.0).all()  # not 23 h seen yet
    # from 23:00 the previous day holds 92 of its 96 windows at 150 (the first one opened at 00:00)
    assert scored[pd.Timestamp("2026-10-02 00:00")] == pytest.approx(1.5)


def test_prev_day_median_wraps_round_the_week():
    base = pd.DataFrame({"zone_id": 1, "dow": [1] * 96 + [7] * 96, "slot": list(range(96)) * 2,
                         "median": [1.0] * 96 + [2.0] * 96, "sigma": 1.0})  # fmt: skip
    out = A.with_prev_day(base).set_index(["dow", "slot"])["prev_day_median"]
    assert out[(1, 0)] == 96 * 2.0  # Sunday 00:00 looks back over Saturday
    assert out[(1, 10)] == 86 * 2.0 + 10 * 1.0


@pytest.fixture
def case():
    anomalies = pd.DataFrame({
        "anomaly_id": ["spike-a", "drop-b"], "kind": ["spike", "drop"], "zone_id": np.int32([1, 2]),
        "hour": pd.to_datetime(["2026-10-01 10:00", "2026-10-01 15:00"]),
        "base_pickups": [50, 50], "delta": [100, -20],
    })  # fmt: skip
    ws = lambda s: pd.Timestamp(f"2026-10-01 {s}")  # noqa: E731
    flags = pd.DataFrame({
        "zone_id": np.int32([1, 1, 1, 3]),
        "window_start": [ws("09:30"), ws("09:45"), ws("10:00"), ws("20:00")],
        "kind": ["spike", "spike", "spike", "spike"], "score": 9.0,
    })  # fmt: skip
    return flags, anomalies


def test_evaluate_counts_incidents_recall_and_delay(case):
    flags, anomalies = case
    r = A.evaluate(flags, anomalies)
    assert r["incidents"] == 2  # three consecutive windows of zone 1 are one incident; zone 3 is another
    assert r["true_incidents"] == 1 and r["false_incidents"] == 1
    assert r["detected_ids"] == ["spike-a"] and r["recall"] == 0.5
    assert r["precision"] == 0.5 and r["f1"] == 0.5
    assert r["recall_by_size"] == {"under_50pct": {"anomalies": 1, "recall": 0.0},
                                   "over_100pct": {"anomalies": 1, "recall": 1.0}}  # fmt: skip
    assert r["median_delay_minutes"] == 30.0  # first overlapping window 09:30-10:30 closes 30 min into the hour


def test_a_flag_of_the_wrong_kind_does_not_detect(case):
    flags, anomalies = case
    wrong = flags.assign(kind="drop", zone_id=np.int32(2), window_start=pd.Timestamp("2026-10-01 15:00"))
    assert A.evaluate(wrong.assign(kind="spike"), anomalies)["detected"] == 0
    assert A.evaluate(wrong, anomalies)["detected"] == 1


def test_gate_passes_on_the_frozen_october_sample():
    if not (A.FIXTURES / "windows.parquet").exists():
        pytest.skip("fixtures are written by `python -m mobility_lakehouse.anomaly evaluate`")
    res = A.gate()
    assert res["ok"], res
