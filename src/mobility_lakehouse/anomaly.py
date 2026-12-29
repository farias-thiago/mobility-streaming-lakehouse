"""Zone demand anomalies: a seasonal robust z-score, two simpler baselines, and their evaluation on injected anomalies.

Unit of detection: pickups per zone in a 1-hour window that slides every 15 minutes, the same windows the Flink job
emits. Each method flags a window as a spike or a drop; consecutive flagged windows of one zone and kind form an
incident. An incident is a true positive when it overlaps an injected anomaly of the same zone and kind.

Methods:
- seasonal (the one the stream runs): z = (pickups - expected) / sigma. The baseline in force for a month is median
  and MAD per zone, day of week and 15-minute slot (pooled with the two neighbouring slots), over the 13 weeks before
  that month; sigma = max(1.4826 MAD, sqrt(median)), so quiet slots are not judged by a near-zero spread. Expected
  = median × the zone's level: its pickups over the previous 24 hours (96 windows, a quiet one counting as zero)
  over the baseline's for the same 96 slots, once the zone has been seen for 23 of those hours, clipped to 0.5..2.
  The level absorbs a seasonal shift the baseline has not caught up with yet.
- static: one band per zone from all its windows in the same 13 weeks (a quantile on each side), no time of day.
- rolling: z against the mean and spread of the zone's previous 24 hours of windows, no history.

Each method has one threshold, tuned on the September replay; metrics are reported on October, which tuning never
sees. The volume guard (min_median) is fixed, not tuned.

    python -m mobility_lakehouse.anomaly baseline      # history months → seasonal and static baselines
    python -m mobility_lakehouse.anomaly tune          # replay log → thresholds for the three methods (model.json)
    python -m mobility_lakehouse.anomaly load          # seasonal baseline → Postgres, where the Flink job looks it up
    python -m mobility_lakehouse.anomaly evaluate      # Flink's scored windows → metrics, parity, CI fixtures
    python -m mobility_lakehouse.anomaly gate          # CI: re-score the frozen October sample, compare to the record
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
DATA = ROOT / "data"
MODEL_DIR = ROOT / "anomaly"
MODEL = MODEL_DIR / "model.json"
RECORD = MODEL_DIR / "eval_record.json"
FIXTURES = MODEL_DIR / "fixtures"
HISTORY = ["2026-06", "2026-07", "2026-08", "2026-09"]  # raw months the baselines learn from (no injections)
TRAIN_WEEKS = 13
POOL_SLOTS = 1  # each slot also learns from this many neighbouring 15-minute slots on each side
LEVEL_WINDOW, LEVEL_COVERAGE, LEVEL_CLIP = "24h", pd.Timedelta(hours=23), (0.5, 2.0)
WEEK_SLOTS, DAY_SLOTS = 7 * 96, 96
SLIDE = pd.Timedelta(minutes=15)
SIZE = pd.Timedelta(hours=1)
STEPS = SIZE // SLIDE
WATERMARK = pd.Timedelta(minutes=2)
MIN_MEDIAN = 10.0  # windows of zones quieter than this are not judged (fixed, not tuned)
TUNE, TEST = "2026-09", "2026-10"
GRIDS = {
    "seasonal": [round(x, 2) for x in np.arange(2.0, 10.01, 0.25)],
    "rolling": [round(x, 2) for x in np.arange(2.0, 10.01, 0.25)],
    "static": [0.9, 0.95, 0.975, 0.99, 0.995, 0.999],
}
KEY = ["zone_id", "window_start"]


# ---------- windows ----------


def slot_key(window_start: pd.Series) -> pd.DataFrame:
    """Day of week as Flink's DAYOFWEEK numbers it (1 = Sunday) and the 15-minute slot of the day (0..95)."""
    return pd.DataFrame(
        {"dow": ((window_start.dt.day_of_week + 1) % 7 + 1).astype("int32"),
         "slot": (window_start.dt.hour * 4 + window_start.dt.minute // 15).astype("int32")},
        index=window_start.index,
    )  # fmt: skip


def bucket_counts(pickups: pd.DataFrame) -> pd.DataFrame:
    """Pickups per zone and 15-minute bucket: (zone_id, bucket, n)."""
    bucket = pickups["event_time"].dt.floor(SLIDE)
    return pickups.assign(bucket=bucket).groupby(["zone_id", "bucket"]).size().rename("n").reset_index()


def history_windows(pickups: pd.DataFrame) -> pd.DataFrame:
    """Every zone × window over the history span, zeros included (a quiet hour is a real observation).

    Takes pickups (zone_id, event_time) or bucket counts already made by bucket_counts (zone_id, bucket, n).
    """
    counts = pickups if "n" in pickups else bucket_counts(pickups)
    grid = pd.date_range(counts["bucket"].min(), counts["bucket"].max(), freq=SLIDE)
    zones = np.sort(counts["zone_id"].unique())
    per = counts.groupby(["zone_id", "bucket"])["n"].sum()
    mat = per.unstack(fill_value=0).reindex(index=zones, columns=grid, fill_value=0).to_numpy()
    csum = np.concatenate([np.zeros((len(zones), 1), dtype=np.int64), mat.cumsum(axis=1)], axis=1)
    windows = csum[:, STEPS:] - csum[:, :-STEPS]  # window i covers buckets i .. i+3
    starts = grid[: windows.shape[1]]
    return pd.DataFrame({
        "zone_id": np.repeat(zones, len(starts)).astype("int32"),
        "window_start": np.tile(starts, len(zones)),
        "pickups": windows.ravel(),
    })  # fmt: skip


def stream_windows(log: pd.DataFrame) -> pd.DataFrame:
    """The windows a 1 h / 15 min hopping window over the stream emits, from the replay log (used for tuning).

    Like Flink: only first copies of valid events that were not dropped as too late, and an event counts in a window
    only if it arrives before the watermark (highest event time so far minus 2 min) passes that window's end.
    Windows with no pickups are never emitted.
    """
    sent = log[~log["is_duplicate"] & log["invalid_rule"].isna()].sort_values("seq")
    sent = sent.assign(watermark=sent["event_time"].cummax() - WATERMARK)
    sent = sent[(sent["late_bucket"] != "beyond") & (sent["event_type"] == "TRIP_STARTED")]
    bucket = sent["event_time"].dt.floor(SLIDE)
    parts = []
    for k in range(STEPS):
        start = bucket - k * SLIDE
        on_time = start + SIZE > sent["watermark"]
        parts.append(pd.DataFrame({"zone_id": sent["zone_id"][on_time], "window_start": start[on_time]}))
    out = pd.concat(parts).groupby(KEY).size().rename("pickups").reset_index()
    out["zone_id"] = out["zone_id"].astype("int32")
    return out


# ---------- baselines ----------


def training_windows(history: pd.DataFrame, month: str) -> pd.DataFrame:
    start = pd.Timestamp(f"{month}-01")
    return history[(history["window_start"] >= start - pd.Timedelta(weeks=TRAIN_WEEKS))
                   & (history["window_start"] < start)]  # fmt: skip


def baselines(history: pd.DataFrame, months: list[str]) -> dict:
    """The baselines in force for each month, each learned only from the weeks before it."""
    seasonal, static = [], []
    for month in months:
        train = training_windows(history, month)
        pooled = pd.concat([train.assign(window_start=train["window_start"] + k * SLIDE)
                            for k in range(-POOL_SLOTS, POOL_SLOTS + 1)])  # fmt: skip
        seasonal.append(with_prev_day(seasonal_baseline(pooled)).assign(model_month=month))
        static.append(static_baseline(train).assign(model_month=month))
    return {"seasonal": pd.concat(seasonal, ignore_index=True), "static": pd.concat(static, ignore_index=True)}


def seasonal_baseline(windows: pd.DataFrame) -> pd.DataFrame:
    df = pd.concat([windows, slot_key(windows["window_start"])], axis=1)
    g = df.groupby(["zone_id", "dow", "slot"])["pickups"]
    med = g.median().rename("median")
    mad = (df.join(med, on=["zone_id", "dow", "slot"]).assign(dev=lambda d: (d["pickups"] - d["median"]).abs())
           .groupby(["zone_id", "dow", "slot"])["dev"].median().rename("mad"))  # fmt: skip
    out = pd.concat([med, mad, g.size().rename("weeks")], axis=1).reset_index()
    out["sigma"] = np.maximum(1.4826 * out["mad"], np.sqrt(out["median"].clip(lower=1)))
    return out


def with_prev_day(baseline: pd.DataFrame) -> pd.DataFrame:
    """Add each slot's sum of medians over the 96 slots before it (the day before, wrapping round the week)."""
    out = []
    for _, g in baseline.groupby("zone_id"):
        idx = ((g["dow"] - 1) * DAY_SLOTS + g["slot"]).to_numpy()
        week = np.zeros(WEEK_SLOTS)
        week[idx] = g["median"].to_numpy()
        csum = np.concatenate([[0.0], np.cumsum(np.concatenate([week, week]))])
        start = idx + WEEK_SLOTS  # position of this slot in the doubled week
        out.append(g.assign(prev_day_median=csum[start] - csum[start - DAY_SLOTS]))
    return pd.concat(out).sort_index()


def static_baseline(windows: pd.DataFrame) -> pd.DataFrame:
    g = windows.groupby("zone_id")["pickups"]
    rows = [g.median().rename("zone_median")]
    for q in GRIDS["static"]:
        rows += [g.quantile(1 - q).rename(f"lo_{q}"), g.quantile(q).rename(f"hi_{q}")]
    return pd.concat(rows, axis=1).reset_index()


# ---------- methods: each returns the flagged windows (zone_id, window_start, kind, score) ----------


def _flags(df: pd.DataFrame, high: pd.Series, low: pd.Series, score: pd.Series) -> pd.DataFrame:
    kind = np.where(high, "spike", np.where(low, "drop", None))
    out = df.loc[high | low, KEY].assign(kind=kind[(high | low).to_numpy()], score=score[high | low])
    return out.reset_index(drop=True)


def with_month(windows: pd.DataFrame) -> pd.DataFrame:
    return windows.assign(model_month=windows["window_start"].dt.strftime("%Y-%m"))


def score_seasonal(windows: pd.DataFrame, baseline: pd.DataFrame) -> pd.DataFrame:
    df = pd.concat([with_month(windows), slot_key(windows["window_start"])], axis=1)
    cols = ["zone_id", "dow", "slot", "model_month"]
    df = df.merge(baseline[[*cols, "median", "sigma", "prev_day_median"]], on=cols, how="left")
    df = df.sort_values(KEY).reset_index(drop=True)
    # the zone's previous 24 h of emitted windows: the ingest job runs the same OVER window (10_ingest.sql)
    # rolling works on numbers: the start as integer nanoseconds (pandas may hold it in another unit)
    g = df.assign(ts=df["window_start"].dt.as_unit("ns").astype("int64")).set_index("window_start").groupby("zone_id")
    df["pickups_prev_day"] = g["pickups"].rolling(LEVEL_WINDOW, closed="left").sum().fillna(0).to_numpy()
    df["first_in_day"] = pd.to_datetime(g["ts"].rolling(LEVEL_WINDOW, closed="both").min().to_numpy(), unit="ns")
    seen = df["first_in_day"] <= df["window_start"] - LEVEL_COVERAGE
    with np.errstate(divide="ignore", invalid="ignore"):
        level = np.where(seen & (df["prev_day_median"] > 0), df["pickups_prev_day"] / df["prev_day_median"], 1.0)
    df["level"] = np.clip(np.nan_to_num(level, nan=1.0), *LEVEL_CLIP)
    df["expected"] = df["median"] * df["level"]
    df["sigma_adj"] = np.maximum(df["sigma"] * df["level"], np.sqrt(df["expected"].clip(lower=1)))
    df["z"] = (df["pickups"] - df["expected"]) / df["sigma_adj"]
    return df


def seasonal(windows: pd.DataFrame, baseline: pd.DataFrame, threshold: float) -> pd.DataFrame:
    df = score_seasonal(windows, baseline)
    judged = df["expected"] >= MIN_MEDIAN
    return _flags(df, judged & (df["z"] >= threshold), judged & (df["z"] <= -threshold), df["z"])


def static(windows: pd.DataFrame, bands: pd.DataFrame, q: float) -> pd.DataFrame:
    cols = ["zone_id", "model_month", "zone_median", f"lo_{q}", f"hi_{q}"]
    df = with_month(windows).merge(bands[cols], on=["zone_id", "model_month"], how="left")
    judged = df["zone_median"] >= MIN_MEDIAN
    high, low = judged & (df["pickups"] > df[f"hi_{q}"]), judged & (df["pickups"] < df[f"lo_{q}"])
    return _flags(df, high, low, df["pickups"].astype(float))


def rolling(windows: pd.DataFrame, threshold: float) -> pd.DataFrame:
    df = windows.sort_values(KEY).reset_index(drop=True)
    r = df.set_index("window_start").groupby("zone_id")["pickups"].rolling("24h", closed="left", min_periods=16)
    df["mean"], df["std"] = r.mean().to_numpy(), r.std().to_numpy()
    sigma = np.maximum(df["std"].fillna(0), np.sqrt(df["mean"].clip(lower=1)))
    df["z"] = (df["pickups"] - df["mean"]) / sigma
    judged = df["mean"] >= MIN_MEDIAN
    return _flags(df, judged & (df["z"] >= threshold), judged & (df["z"] <= -threshold), df["z"])


def run(method: str, param: float, windows: pd.DataFrame, base: dict) -> pd.DataFrame:
    if method == "seasonal":
        return seasonal(windows, base["seasonal"], param)
    if method == "static":
        return static(windows, base["static"], param)
    return rolling(windows, param)


# ---------- evaluation ----------


def incidents(flags: pd.DataFrame) -> pd.DataFrame:
    """Consecutive flagged windows of one zone and kind are one incident."""
    if flags.empty:
        return pd.DataFrame(columns=["zone_id", "kind", "start", "end"])
    f = flags.sort_values(["zone_id", "kind", "window_start"]).reset_index(drop=True)
    new = (
        (f["zone_id"] != f["zone_id"].shift())
        | (f["kind"] != f["kind"].shift())
        | (f["window_start"] - f["window_start"].shift() != SLIDE)
    )
    f["incident"] = new.cumsum()
    g = f.groupby("incident")
    return pd.DataFrame({
        "zone_id": g["zone_id"].first(), "kind": g["kind"].first(),
        "start": g["window_start"].min(), "end": g["window_start"].max() + SIZE,
    }).reset_index(drop=True)  # fmt: skip


def evaluate(flags: pd.DataFrame, anomalies: pd.DataFrame) -> dict:
    """Precision over incidents, recall over injected anomalies, and detection delay in event time.

    Delay = end of the first flagged window that overlaps the anomaly hour, minus the hour's start: the moment that
    window closes (the watermark adds 2 minutes more in the stream).
    """
    inc = incidents(flags)
    m = inc.merge(anomalies, on=["zone_id", "kind"], how="left")
    hit = m["hour"].notna() & (m["start"] < m["hour"] + SIZE) & (m["end"] > m["hour"])
    tp_inc = m.loc[hit, ["zone_id", "kind", "start"]].drop_duplicates()
    fw = flags.merge(anomalies, on=["zone_id", "kind"])
    fw = fw[(fw["window_start"] < fw["hour"] + SIZE) & (fw["window_start"] + SIZE > fw["hour"])]
    delay = (fw.groupby("anomaly_id")["window_start"].min() + SIZE - anomalies.set_index("anomaly_id")["hour"]).dropna()
    detected = set(delay.index)
    n_inc, tp, n_anom = len(inc), len(tp_inc), len(anomalies)
    precision = tp / n_inc if n_inc else 0.0
    recall = len(detected) / n_anom if n_anom else 0.0
    f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
    minutes = delay.dt.total_seconds() / 60
    by_kind = {k: round(float(anomalies[anomalies["kind"] == k]["anomaly_id"].isin(detected).mean()), 4)
               for k in ("spike", "drop")}  # fmt: skip
    size = anomalies["delta"].abs() / anomalies["base_pickups"]
    bins = pd.cut(size, [0, 0.5, 1.0, np.inf], right=False, labels=["under_50pct", "50_to_100pct", "over_100pct"])
    by_size = {str(b): {"anomalies": int((bins == b).sum()),
                        "recall": round(float(anomalies.loc[bins == b, "anomaly_id"].isin(detected).mean()), 4)}
               for b in bins.cat.categories if (bins == b).any()}  # fmt: skip
    return {
        "anomalies": n_anom, "detected": len(detected), "recall_by_size": by_size,
        "incidents": n_inc, "true_incidents": tp,
        "false_incidents": n_inc - tp, "precision": round(precision, 4), "recall": round(recall, 4),
        "f1": round(f1, 4), "recall_by_kind": by_kind,
        "median_delay_minutes": float(minutes.median()) if len(minutes) else None,
        "detected_ids": sorted(detected),
    }  # fmt: skip


def anomaly_table(manifest: dict) -> pd.DataFrame:
    a = pd.DataFrame(manifest["anomalies"])
    a["hour"] = pd.to_datetime(a["hour"])
    a["zone_id"] = a["zone_id"].astype("int32")
    a["size"] = a["delta"].abs() / a["base_pickups"]
    return a


def period(df: pd.DataFrame, col: str, month: str) -> pd.DataFrame:
    return df[df[col].dt.strftime("%Y-%m") == month]


def tune(windows: pd.DataFrame, anomalies: pd.DataFrame, base: dict) -> dict:
    """Best threshold per method on the tuning month; ties go to the stricter threshold (fewer alerts)."""
    w, a = period(windows, "window_start", TUNE), period(anomalies, "hour", TUNE)
    out = {}
    for method, grid in GRIDS.items():
        scored = [(evaluate(run(method, p, w, base), a)["f1"], p) for p in grid]
        best = max(f for f, _ in scored)
        out[method] = max(p for f, p in scored if f == best)
    return out


def report(windows: pd.DataFrame, anomalies: pd.DataFrame, base: dict, params: dict) -> dict:
    res = {}
    for name, month in (("tune", TUNE), ("test", TEST)):
        w, a = period(windows, "window_start", month), period(anomalies, "hour", month)
        res[name] = {m: evaluate(run(m, params[m], w, base), a) | {"param": params[m]} for m in GRIDS}
    return res


# ---------- I/O ----------


def load_bases() -> dict:
    return {"seasonal": pd.read_parquet(DATA / "anomaly" / "seasonal.parquet"),
            "static": pd.read_parquet(DATA / "anomaly" / "static.parquet")}  # fmt: skip


def history_pickups(months: list[str]) -> pd.DataFrame:
    import pyarrow.parquet as pq  # noqa: PLC0415

    from mobility_lakehouse.events import COLUMNS, clean, download

    counts = []
    for month in months:
        # the cleaning rules are row by row, so a month can be read in batches: memory stays flat (Airflow has 2 GB)
        for batch in pq.ParquetFile(download(month, DATA / "tlc")).iter_batches(1_000_000, columns=list(COLUMNS)):
            trips, _ = clean(batch.to_pandas(), month, with_ids=False)
            pickups = pd.DataFrame({"zone_id": trips["pickup_zone"].astype("int32"), "event_time": trips["pickup_at"]})
            counts.append(bucket_counts(pickups))
    return pd.concat(counts, ignore_index=True)


def months_before(month: str) -> list[str]:
    """The raw months that cover the TRAIN_WEEKS weeks before `month` starts."""
    start = pd.Timestamp(f"{month}-01")
    first = (start - pd.Timedelta(weeks=TRAIN_WEEKS)).to_period("M")
    return [str(m) for m in pd.period_range(first, start.to_period("M") - 1, freq="M")]


def retrain(month: str) -> dict:
    """The baseline in force for `month`, learned from the weeks before it; replaces that month's rows only."""
    new = baselines(history_windows(history_pickups(months_before(month))), [month])
    (DATA / "anomaly").mkdir(parents=True, exist_ok=True)
    for name, df in new.items():
        path = DATA / "anomaly" / f"{name}.parquet"
        old = pd.read_parquet(path) if path.exists() else df.iloc[:0]
        pd.concat([old[old["model_month"] != month], df], ignore_index=True).to_parquet(path, index=False)
    loaded = cmd_load(months=[month])
    return {"month": month, "trained_on": months_before(month), "zones": int(new["seasonal"]["zone_id"].nunique()),
            "rows": int(len(new["seasonal"])), "loaded": loaded}  # fmt: skip


def cmd_baseline() -> None:
    windows = history_windows(history_pickups(HISTORY))
    (DATA / "anomaly").mkdir(parents=True, exist_ok=True)
    for name, df in baselines(windows, [TUNE, TEST]).items():
        df.to_parquet(DATA / "anomaly" / f"{name}.parquet", index=False)
    print(f"history windows: {len(windows):,} from {HISTORY[0]} to {HISTORY[-1]}")


def cmd_tune() -> None:
    from mobility_lakehouse.verify import REPLAY

    manifest = json.loads((REPLAY / "manifest.json").read_text())
    windows = stream_windows(pd.read_parquet(REPLAY / "events.parquet"))
    anomalies, base = anomaly_table(manifest), load_bases()
    params = tune(windows, anomalies, base)
    MODEL_DIR.mkdir(exist_ok=True)
    model = {"method": "seasonal", "threshold": params["seasonal"], "min_median": MIN_MEDIAN,
             "window": "1 h hopping every 15 min", "train_weeks": TRAIN_WEEKS, "pool_slots": POOL_SLOTS,
             "level": {"window": LEVEL_WINDOW, "coverage_hours": 23, "clip": LEVEL_CLIP},
             "tuned_on": TUNE, "baselines": params}  # fmt: skip
    MODEL.write_text(json.dumps(model, indent=2) + "\n")
    res = report(windows, anomalies, base, params)
    print(json.dumps({k: {m: {x: v[x] for x in ("precision", "recall", "f1", "median_delay_minutes", "param")}
                          for m, v in r.items()} for k, r in res.items()}, indent=2))  # fmt: skip


def _psql(sql: str, db: str, stdin: bytes | None = None) -> str:
    """Run SQL in the catalog Postgres: direct when MOBILITY_FEATURES_DSN is set (in Airflow), else docker exec."""
    dsn = os.environ.get("MOBILITY_FEATURES_DSN")
    if dsn:
        import psycopg  # noqa: PLC0415

        with psycopg.connect(dsn.rsplit("/", 1)[0] + "/" + db, autocommit=True) as conn, conn.cursor() as cur:
            if stdin is not None:
                with cur.copy(sql) as copy:
                    copy.write(stdin)
                return ""
            out = []
            for statement in [x for x in sql.split(";") if x.strip()]:
                cur.execute(statement)
                if cur.description:
                    out += ["|".join(map(str, row)) for row in cur.fetchall()]
            return "\n".join(out)
    from mobility_lakehouse.flink import COMPOSE

    cmd = [*COMPOSE, "exec", "-T", "catalog-db", "psql", "-v", "ON_ERROR_STOP=1", "-qAt", "-U", "iceberg", "-d", db]
    return subprocess.run([*cmd, "-c", sql], input=stdin, check=True, capture_output=True).stdout.decode()


COLUMNS = ["zone_id", "dow", "slot", "model_month", "median", "sigma", "prev_day_median"]


def cmd_load(months: list[str] | None = None) -> int:
    """The seasonal baseline goes to Postgres, where the scoring job looks it up; `months` replaces only those."""
    if "features" not in _psql("SELECT datname FROM pg_database", "iceberg").split():
        _psql("CREATE DATABASE features", "iceberg")
    _psql("CREATE TABLE IF NOT EXISTS zone_baseline (zone_id int, dow int, slot int, model_month text, "
          "median double precision, sigma double precision, prev_day_median double precision, "
          "PRIMARY KEY (zone_id, dow, slot, model_month))", "features")  # fmt: skip
    b = load_bases()["seasonal"][COLUMNS]
    if months:
        b = b[b["model_month"].isin(months)]
        _psql("DELETE FROM zone_baseline WHERE model_month IN (" + ", ".join(f"'{m}'" for m in months) + ")",
              "features")  # fmt: skip
    else:
        _psql("TRUNCATE zone_baseline", "features")
    _psql("COPY zone_baseline FROM STDIN WITH (FORMAT csv)", "features", b.to_csv(index=False, header=False).encode())
    n = int(_psql("SELECT count(*) FROM zone_baseline", "features").strip())
    print("zone_baseline rows:", n)
    return n


def flink_windows() -> pd.DataFrame:
    from mobility_lakehouse.flink import trino

    rows = trino("SELECT zone_id, window_start, pickups, expected, z, alert_kind FROM gold.zone_demand_1h")
    df = pd.DataFrame(rows, columns=[*KEY, "pickups", "expected", "z", "alert_kind"])
    df["window_start"] = pd.to_datetime(df["window_start"])
    df["zone_id"] = df["zone_id"].astype("int32")
    return df


def cmd_evaluate() -> None:
    from mobility_lakehouse.verify import REPLAY

    manifest = json.loads((REPLAY / "manifest.json").read_text())
    model, base, anomalies = json.loads(MODEL.read_text()), load_bases(), anomaly_table(manifest)
    gold = flink_windows()
    windows = gold[[*KEY, "pickups"]]
    # parity: the stream's alerts must be exactly what this module flags on the same windows
    ours = seasonal(windows, base["seasonal"], model["threshold"]).set_index(KEY)["kind"]
    theirs = gold.dropna(subset=["alert_kind"]).set_index(KEY)["alert_kind"]
    both = pd.concat([ours.rename("python"), theirs.rename("flink")], axis=1)
    mismatches = int((both["python"] != both["flink"]).sum())
    z_gap = (score_seasonal(windows, base["seasonal"]).set_index(KEY)["z"] - gold.set_index(KEY)["z"]).abs().max()
    emulated = stream_windows(pd.read_parquet(REPLAY / "events.parquet")).set_index(KEY)["pickups"]
    count_gap = int(
        (emulated.reindex(windows.set_index(KEY).index).fillna(0) != windows.set_index(KEY)["pickups"]).sum()
    )
    res = report(windows, anomalies, base, model["baselines"])
    out = {"windows": len(gold), "alert_windows": int(theirs.size), "parity_alert_mismatches": mismatches,
           "parity_max_z_gap": float(z_gap), "windows_differing_from_log_emulation": count_gap} | res  # fmt: skip
    (DATA / "anomaly_eval.json").write_text(json.dumps(out, indent=2, default=str) + "\n")
    freeze(windows, anomalies, base)
    RECORD.write_text(json.dumps({m: {k: res["test"][m][k] for k in ("precision", "recall", "f1", "param")}
                                  for m in GRIDS}, indent=2) + "\n")  # fmt: skip
    print(json.dumps({k: v for k, v in out.items() if k not in ("tune", "test")}, indent=2))
    for name in ("tune", "test"):
        for m, v in res[name].items():
            print(f"{name:5} {m:9} P={v['precision']:.3f} R={v['recall']:.3f} F1={v['f1']:.3f} "
                  f"delay={v['median_delay_minutes']} param={v['param']}")  # fmt: skip


def freeze(windows: pd.DataFrame, anomalies: pd.DataFrame, base: dict) -> None:
    """The October windows, the baseline rows they use and the October anomalies: enough to re-score in CI."""
    FIXTURES.mkdir(parents=True, exist_ok=True)
    w = period(windows, "window_start", TEST)
    s, st = base["seasonal"], base["static"]
    s[(s["model_month"] == TEST) & s["zone_id"].isin(w["zone_id"])].to_parquet(
        FIXTURES / "seasonal.parquet", index=False
    )
    st[(st["model_month"] == TEST) & st["zone_id"].isin(w["zone_id"])].to_parquet(
        FIXTURES / "static.parquet", index=False
    )
    w.to_parquet(FIXTURES / "windows.parquet", index=False)
    a = period(anomalies, "hour", TEST)[["anomaly_id", "kind", "zone_id", "hour", "base_pickups", "delta"]]
    a.to_parquet(FIXTURES / "anomalies.parquet", index=False)


def gate(tolerance: float = 0.02) -> dict:
    """Re-score the frozen October sample with the committed thresholds; fail on a regression."""
    model, record = json.loads(MODEL.read_text()), json.loads(RECORD.read_text())
    base = {"seasonal": pd.read_parquet(FIXTURES / "seasonal.parquet"),
            "static": pd.read_parquet(FIXTURES / "static.parquet")}  # fmt: skip
    windows = pd.read_parquet(FIXTURES / "windows.parquet")
    anomalies = pd.read_parquet(FIXTURES / "anomalies.parquet")
    got = {m: evaluate(run(m, model["baselines"][m], windows, base), anomalies) for m in GRIDS}
    checks = {
        "seasonal_f1_not_below_record": got["seasonal"]["f1"] >= record["seasonal"]["f1"] - tolerance,
        "seasonal_beats_static": got["seasonal"]["f1"] > got["static"]["f1"],
        "seasonal_beats_rolling": got["seasonal"]["f1"] > got["rolling"]["f1"],
        # the stream alerts with model["threshold"]: the gate must be judging that same threshold
        "stream_threshold_is_the_evaluated_one": model["threshold"] == model["baselines"]["seasonal"],
    }
    return {"f1": {m: got[m]["f1"] for m in GRIDS}, "record_f1": record["seasonal"]["f1"], "checks": checks,
            "ok": all(checks.values())}  # fmt: skip


def main() -> None:
    a = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    a.add_argument("cmd", choices=["baseline", "tune", "load", "evaluate", "gate"])
    cmd = a.parse_args().cmd
    if cmd == "gate":
        res = gate()
        print(json.dumps(res, indent=2))
        sys.exit(0 if res["ok"] else 1)
    {"baseline": cmd_baseline, "tune": cmd_tune, "load": cmd_load, "evaluate": cmd_evaluate}[cmd]()


if __name__ == "__main__":
    main()
