"""Ground truth for the silver windows: what the stream must produce from the replay log."""

from decimal import Decimal

import pandas as pd

from mobility_lakehouse.verify import cents, expected_silver


def log_row(eid, etype, t, zone, total=None, dup=False, rule=None, late="none"):
    return {"event_id": eid, "event_type": etype, "event_time": pd.Timestamp(t), "zone_id": zone,
            "total_amount": total, "is_duplicate": dup, "invalid_rule": rule, "late_bucket": late}  # fmt: skip


def test_money_rounds_half_up_like_flink_decimal_casts():
    assert cents(23.455) == Decimal("23.46")
    assert cents(23.454) == Decimal("23.45")
    assert cents(10) == Decimal("10.00")


def test_windows_skip_duplicates_invalid_and_too_late_events():
    log = pd.DataFrame([
        log_row("a", "TRIP_STARTED", "2026-09-01 00:01", 132),
        log_row("a", "TRIP_STARTED", "2026-09-01 00:01", 132, dup=True),  # second copy: ignored
        log_row("b", "TRIP_ENDED", "2026-09-01 00:04:59", 132, total=20.005),
        log_row("c", "TRIP_ENDED", "2026-09-01 00:05", 132, total=7.5, late="within"),  # late but accepted
        log_row("d", "TRIP_STARTED", "2026-09-01 00:02", 132, late="beyond"),  # too late: not in silver
        log_row("e", "TRIP_STARTED", "2026-09-01 00:02", 999, rule="zone_in_range"),  # dead letter
    ])  # fmt: skip
    out = expected_silver(log).reset_index()
    first = out[out["window_start"] == pd.Timestamp("2026-09-01 00:00")].iloc[0]
    second = out[out["window_start"] == pd.Timestamp("2026-09-01 00:05")].iloc[0]
    assert (first["pickups"], first["dropoffs"], first["revenue"]) == (1, 1, Decimal("20.01"))
    assert (second["pickups"], second["dropoffs"], second["revenue"]) == (0, 1, Decimal("7.50"))
    assert set(out["zone_id"]) == {132}
