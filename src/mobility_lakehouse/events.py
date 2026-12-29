"""Public NYC TLC yellow-taxi trips → a clean trip table → two events per trip (start and end)."""

from __future__ import annotations

import hashlib
from pathlib import Path
from urllib.request import urlretrieve

import numpy as np
import pandas as pd

TLC_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{month}.parquet"
ZONES = range(1, 266)  # TLC taxi zones 1..265 (264 = unknown, 265 = outside NYC)
MAX_TRIP = pd.Timedelta(hours=6)
COLUMNS = {
    "VendorID": "vendor_id",
    "tpep_pickup_datetime": "pickup_at",
    "tpep_dropoff_datetime": "dropoff_at",
    "passenger_count": "passenger_count",
    "trip_distance": "trip_distance_miles",
    "PULocationID": "pickup_zone",
    "DOLocationID": "dropoff_zone",
    "payment_type": "payment_type",
    "fare_amount": "fare_amount",
    "total_amount": "total_amount",
}


def download(month: str, folder: Path) -> Path:
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"yellow_tripdata_{month}.parquet"
    if not path.exists():
        urlretrieve(TLC_URL.format(month=month), path)
    return path


def clean(raw: pd.DataFrame, month: str, with_ids: bool = True) -> tuple[pd.DataFrame, dict[str, int]]:
    """Keep trips that a valid event stream could carry; return the trips and how many each rule removed.

    Raw TLC data has refunds (negative fares), zero-length or multi-day trips and timestamps outside the month.
    Removing them here means every contract violation downstream is one we injected, so the dead-letter count
    can be checked exactly. with_ids=False skips the trip ids (millions of strings) when only counts are needed.
    """
    df = raw.rename(columns=COLUMNS)[list(COLUMNS.values())].copy()
    start = pd.Timestamp(f"{month}-01")
    end = start + pd.offsets.MonthBegin(1)
    rules = {
        "missing_time": df["pickup_at"].isna() | df["dropoff_at"].isna(),
        "outside_month": (df["pickup_at"] < start) | (df["pickup_at"] >= end),
        "not_positive_duration": df["dropoff_at"] <= df["pickup_at"],
        "longer_than_6h": (df["dropoff_at"] - df["pickup_at"]) > MAX_TRIP,
        "zone_out_of_range": ~df["pickup_zone"].isin(ZONES) | ~df["dropoff_zone"].isin(ZONES),
        "negative_amount": (df["fare_amount"] < 0) | (df["total_amount"] < 0) | (df["trip_distance_miles"] < 0),
    }
    removed: dict[str, int] = {}
    keep = pd.Series(True, index=df.index)
    for name, bad in rules.items():
        bad = bad.fillna(False) & keep  # count each trip once, under the first rule it breaks
        removed[name] = int(bad.sum())
        keep &= ~bad
    out = df[keep].reset_index(drop=True)
    if with_ids:
        out.insert(0, "trip_id", [f"{month.replace('-', '')}-{i:08d}" for i in range(len(out))])
    return out, removed


def event_id(trip_id: str, event_type: str) -> str:
    return hashlib.sha1(f"{trip_id}|{event_type}".encode()).hexdigest()[:20]


def to_events(trips: pd.DataFrame) -> pd.DataFrame:
    """Each trip becomes TRIP_STARTED (pickup time and zone) and TRIP_ENDED (dropoff time, zone and amounts)."""
    nullable_int = lambda s: s.round().astype("Int64")  # noqa: E731
    common = {
        "trip_id": trips["trip_id"],
        "vendor_id": nullable_int(trips["vendor_id"]),
        "passenger_count": nullable_int(trips["passenger_count"]),
        "payment_type": nullable_int(trips["payment_type"]),
    }
    started = pd.DataFrame(
        common
        | {
            "event_type": "TRIP_STARTED",
            "event_time": trips["pickup_at"],
            "zone_id": trips["pickup_zone"].astype("int32"),
            "trip_distance_miles": np.nan,
            "fare_amount": np.nan,
            "total_amount": np.nan,
        }
    )
    ended = pd.DataFrame(
        common
        | {
            "event_type": "TRIP_ENDED",
            "event_time": trips["dropoff_at"],
            "zone_id": trips["dropoff_zone"].astype("int32"),
            "trip_distance_miles": trips["trip_distance_miles"],
            "fare_amount": trips["fare_amount"],
            "total_amount": trips["total_amount"],
        }
    )
    events = pd.concat([started, ended], ignore_index=True)
    events.insert(0, "event_id", [event_id(t, e) for t, e in zip(events["trip_id"], events["event_type"], strict=True)])
    return events.sort_values(["event_time", "event_id"], ignore_index=True)
