"""Build report/stream-reliability.html: an interactive snapshot of the streaming lakehouse, from the AWS tables.

    MOBILITY_CATALOG=aws python report/build_report.py

Reads the Iceberg tables on S3 + Glue through Trino's `aws` catalog, the recorded results in docs/results/ and the
anomaly evaluation in mobility_lakehouse.anomaly. Before writing, it runs the page's own JavaScript in Node and
checks that the default view (October, the holdout) reproduces the Python evaluation exactly; it refuses to write a
page whose numbers disagree. Light and dark theme, filters, cross-filtering on click and tooltips (report/engine.js,
Apache ECharts embedded).
"""

from __future__ import annotations

import json
import os
import subprocess
import tempfile
from datetime import UTC, datetime
from html import escape
from pathlib import Path

import pandas as pd
import yaml

from mobility_lakehouse import anomaly as A
from mobility_lakehouse import ops
from mobility_lakehouse.flink import ROOT, trino
from mobility_lakehouse.verify import REPLAY

HERE = Path(__file__).resolve().parent
OUT = HERE / "stream-reliability.html"
ENGINE, SPEC = HERE / "engine.js", HERE / "spec.js"
ECHARTS = HERE / "vendor" / "echarts-6.1.0.min.js"
RESULTS = ROOT / "docs" / "results"
SIZE_LABELS = ["<50%", "50–100%", "≥100%"]
LATE_LABELS = {1: "60–90 min", 2: "90–120 min", 3: "120–150 min", 4: "150–180 min", 5: "≥ 180 min"}


def columnar(df: pd.DataFrame) -> dict:
    """Columns + rows, text columns dictionary-encoded (the engine decodes them)."""
    out = {"cols": list(df.columns), "rows": [], "dicts": {}}
    enc = {}
    for c in df.columns:
        if df[c].dtype == object:
            values = sorted({v for v in df[c] if v is not None})
            out["dicts"][c] = values
            enc[c] = {v: i for i, v in enumerate(values)}
    for rec in df.itertuples(index=False):
        row = []
        for c, v in zip(df.columns, rec, strict=True):
            if c in enc:
                row.append(enc[c][v])
            elif pd.isna(v):
                row.append(None)
            elif isinstance(v, float) and v.is_integer() and c not in ("sizev",):
                row.append(int(v))
            else:
                row.append(v.item() if hasattr(v, "item") else v)
        out["rows"].append(row)
    return out


# ── data ────────────────────────────────────────────────────────────────────────────────────────────────────────


def zones() -> pd.DataFrame:
    z = pd.read_csv(A.DATA / "tlc" / "taxi_zone_lookup.csv").rename(
        columns={"LocationID": "zone_id", "Borough": "borough", "Zone": "zone"})  # fmt: skip
    z["borough"] = z["borough"].replace({"Unknown": "Unknown", "N/A": "Unknown"}).fillna("Unknown")
    return z[["zone_id", "borough", "zone"]].astype({"zone_id": "int32"})


def anomaly_data(z: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame, dict]:
    """Per anomaly: detected by each method and the seasonal delay; per incident: true or false; and the expected
    metrics from the same evaluation code CI gates on."""
    manifest = json.loads((REPLAY / "manifest.json").read_text())
    model, base, an = json.loads(A.MODEL.read_text()), A.load_bases(), A.anomaly_table(manifest)
    windows = A.flink_windows()[[*A.KEY, "pickups"]]
    params = model["baselines"]
    detected: dict[str, set] = {m: set() for m in A.GRIDS}
    delays: dict[str, float] = {}
    incident_rows, expected = [], {}
    for month in (A.TUNE, A.TEST):
        w, a = A.period(windows, "window_start", month), A.period(an, "hour", month)
        for method in A.GRIDS:
            flags = A.run(method, params[method], w, base)
            ev = A.evaluate(flags, a)
            detected[method] |= set(ev["detected_ids"])
            expected[(month, method)] = ev
            inc = A.incidents(flags)
            m = inc.merge(a, on=["zone_id", "kind"], how="left")
            hit = m["hour"].notna() & (m["start"] < m["hour"] + A.SIZE) & (m["end"] > m["hour"])
            true = set(map(tuple, m.loc[hit, ["zone_id", "kind", "start"]].drop_duplicates().to_numpy()))
            for r in inc.itertuples(index=False):
                incident_rows.append({"method": method, "month": month, "kind": r.kind, "zone_id": int(r.zone_id),
                                      "tp": int((r.zone_id, r.kind, r.start) in true)})  # fmt: skip
            if method == "seasonal":
                fw = flags.merge(a, on=["zone_id", "kind"])
                fw = fw[(fw["window_start"] < fw["hour"] + A.SIZE) & (fw["window_start"] + A.SIZE > fw["hour"])]
                d = fw.groupby("anomaly_id")["window_start"].min() + A.SIZE - a.set_index("anomaly_id")["hour"]
                delays |= (d.dropna().dt.total_seconds() / 60).to_dict()
    an = an.merge(z, on="zone_id", how="left")
    an["size_bucket"] = pd.cut(an["size"], [0, 0.5, 1.0, float("inf")], right=False, labels=SIZE_LABELS).astype(str)
    anom = pd.DataFrame({
        "month": an["hour"].dt.strftime("%Y-%m"), "kind": an["kind"], "size": an["size_bucket"],
        "borough": an["borough"], "zone": an["zone"], "hour": an["hour"].dt.strftime("%m/%d %H:00"),
        "base": an["base_pickups"], "delta": an["delta"], "sizev": an["size"].round(4),
        **{m: an["anomaly_id"].isin(detected[m]).astype(int) for m in A.GRIDS},
        "delay": an["anomaly_id"].map(delays),
    })  # fmt: skip
    inc = pd.DataFrame(incident_rows).merge(z[["zone_id", "borough"]], on="zone_id", how="left").drop(columns="zone_id")
    return anom, inc[["method", "month", "kind", "borough", "tp"]], expected


def demand_data(z: pd.DataFrame) -> pd.DataFrame:
    pickups = pd.DataFrame(trino(
        "SELECT CAST(date_trunc('hour', window_start) AS VARCHAR), zone_id, sum(pickups) "
        "FROM silver.zone_demand_5m GROUP BY 1, 2"), columns=["hour", "zone_id", "pickups"])  # fmt: skip
    alerts = pd.DataFrame(trino(
        "SELECT CAST(date_trunc('hour', window_start) AS VARCHAR), zone_id, count_if(alert_kind = 'spike'), "
        "count_if(alert_kind = 'drop') FROM gold.zone_demand_1h WHERE alert_kind IS NOT NULL GROUP BY 1, 2"),
        columns=["hour", "zone_id", "spikes", "drops"])  # fmt: skip
    d = pickups.merge(alerts, on=["hour", "zone_id"], how="left").fillna({"spikes": 0, "drops": 0})
    d = d.merge(z[["zone_id", "borough"]], on="zone_id", how="left")
    d["hour"] = d["hour"].str.slice(0, 13)
    d["month"] = d["hour"].str.slice(0, 7)
    d = d[d["month"].isin([A.TUNE, A.TEST]) & (d["hour"].str.slice(8, 10) <= "03")]  # the replayed days, 1 to 3
    g = d.groupby(["hour", "month", "borough"], as_index=False)[["pickups", "spikes", "drops"]].sum()
    return g.astype({"pickups": int, "spikes": int, "drops": int})


def correctness_data() -> dict:
    late = pd.DataFrame(trino(
        "SELECT CASE WHEN minutes_behind < 90 THEN 1 WHEN minutes_behind < 120 THEN 2 WHEN minutes_behind < 150 THEN 3 "
        "WHEN minutes_behind < 180 THEN 4 ELSE 5 END, event_type, count(*) FROM silver.late_events GROUP BY 1, 2"),
        columns=["bucket", "event_type", "n"])  # fmt: skip
    dlq = pd.DataFrame(
        trino("SELECT rule, count(*) FROM bronze.trip_events_rejected GROUP BY 1"), columns=["rule", "n"]
    )
    contract = yaml.safe_load(ops.CONTRACT.read_text())
    dq = [{"check": name, "value": float(trino(sql)[0][0] or 0), "max": float(contract["quality"][name]["max"])}
          for name, sql in ops.quality_sql(contract).items()]  # fmt: skip
    reconcile = len(trino((ROOT / "trino" / "reconcile.sql").read_text()))
    return {"late": late, "dlq": dlq, "dq": dq, "reconcile": reconcile,
            "chaos": json.loads((RESULTS / "chaos_aws.json").read_text())}  # fmt: skip


# ── HTML pieces ─────────────────────────────────────────────────────────────────────────────────────────────────


def table(head: list[str], rows: list[list[str]], left: bool = False) -> str:
    th = "".join(f"<th>{escape(h)}</th>" for h in head)
    tr = "".join("<tr>" + "".join(f"<td>{escape(str(c))}</td>" for c in r) + "</tr>" for r in rows)
    cls = ' class="left"' if left else ""
    return f'<div class="tablewrap"><table{cls}><thead><tr>{th}</tr></thead><tbody>{tr}</tbody></table></div>'


def panel(title: str, sub: str, body: str, wide: bool = False) -> str:
    return (
        f'<article class="panel{" wide" if wide else ""}"><h3>{escape(title)}</h3><p>{escape(sub)}</p>{body}</article>'
    )


def chart(cid: str, height: int = 280) -> str:
    return f'<div class="echart" id="{cid}" style="height:{height}px"></div>'


def ai_note(text: str) -> str:
    return f'<div class="ai"><b>AI in the pipeline</b><p>{text}</p></div>'


def page(pid: str, eyebrow: str, title: str, sub: str, body: str, ai: str = "", filters: bool = True) -> str:
    return (
        f'<section id="{pid}" class="page"><header><div class="eyebrow">{eyebrow}</div>'
        f"<h1>{escape(title)}</h1><p>{escape(sub)}</p></header>{ai_note(ai) if ai else ''}"
        f"{'<div class=filters></div>' if filters else ''}{body}</section>"
    )


def kpi_row(*ids: str) -> str:
    return (
        f'<div class="kpis k{len(ids)}">' + "".join(f'<article class="kpi" id="{i}"></article>' for i in ids) + "</div>"
    )


def static_kpis(items: list[tuple[str, str, str, str]]) -> str:
    cards = "".join(
        f'<article class="kpi"><span>{escape(t)}</span><strong>{escape(v)}</strong>'
        f'<div class="delta {tone}">{escape(d)}</div></article>'
        for t, v, d, tone in items
    )
    return f'<div class="kpis k{len(items)}">{cards}</div>'


def anomalies_page() -> str:
    body = (
        kpi_row("k_f1", "k_recall", "k_precision", "k_delay")
        + '<div class="grid">'
        + panel("Seasonal detector vs two baselines", "Same windows, thresholds tuned on September only · current filters", chart("c_methods", 260))
        + panel("Caught by anomaly size", "Injected change as a share of the zone's usual pickups · click a size", chart("c_size", 260))
        + '</div><div class="grid">'
        + panel("Caught by kind", "Drops are harder: the baselines catch none · click a kind", chart("c_kind", 260))
        + panel("Anomalies by borough", "Injected and caught by the seasonal detector · click a borough", chart("c_borough", 260))
        + "</div>"
        + panel("Pickups per hour", "Silver 5-minute windows summed per hour; hover for the alerts in that hour · follows month and borough",
                chart("c_demand", 260), wide=True)
        + panel("Largest anomalies the seasonal detector missed", "Biggest injected change first · follows the filters", '<div id="b_missed"></div>', wide=True)
    )  # fmt: skip
    return page(
        "anomalies", "STREAM RELIABILITY / ANOMALIES", "Zone demand anomalies",
        "300 anomalies injected into the replay (spikes and drops, 30% to 200% of a zone-hour's pickups); September "
        "tuned the thresholds, October is the holdout the page opens on.",
        body,
        "A <b>seasonal robust z-score scores every 1-hour zone window inside the stream</b> (Flink job "
        "score-zone-demand): a baseline per zone, day of week and 15-minute slot, learned from the 13 weeks before the "
        "month and looked up in Postgres, times the zone's level over the previous 24 hours. Alerts go to a Kafka topic; "
        "the same code in Python gives exactly the same alerts on the same windows.",
    )  # fmt: skip


def correctness_page(c: dict) -> str:
    checks = c["chaos"]["checks"]
    a = lambda k: checks[k]["actual"]  # noqa: E731
    kpis = static_kpis([
        ("Events in bronze", f"{a('bronze_rows'):,}", f"= expected · {a('bronze_distinct_event_ids'):,} distinct ids", "good"),
        ("Silver cells off the ground truth", f"{a('silver_cells_that_differ_from_ground_truth')}",
         f"over {a('silver_windows'):,} windows", "good"),
        ("Too-late events", f"{a('late_events'):,}", "exactly the injected ones", "good"),
        ("Stream vs batch", f"{c['reconcile']}", "windows differ after a batch recompute", "good"),
    ])  # fmt: skip
    timeline = table(["Time", "Event"], [[t["t"], t["event"] + (f" ({t['detail']})" if t.get("detail") else "")]
                                          for t in c["chaos"]["timeline"]], left=True)  # fmt: skip
    dq = table(["Check (from the contract)", "Value", "Allowed", "Status"],
               [[r["check"].replace("_", " "), f"{r['value']:.4g}", f"≤ {r['max']:g}", "pass" if r["value"] <= r["max"] else "FAIL"]
                for r in c["dq"]])  # fmt: skip
    body = (
        kpis
        + '<div class="grid">'
        + panel("Chaos test on AWS", "Two TaskManager kills (SIGKILL) and a savepoint while 8,000 events/s were arriving",
                timeline)
        + panel("Data quality bounds", "Computed now on the AWS tables; the data_quality DAG runs the same queries", dq)
        + '</div><div class="grid">'
        + panel("Too-late events by how far behind", "Over an hour behind the latest event of their partition: counted, "
                "never silently dropped · filter by event type", chart("c_late", 240))
        + panel("Dead-letter topic by contract rule", "Events breaking the contract never reach bronze", chart("c_dlq", 240))
        + "</div>"
    )  # fmt: skip
    return page(
        "correctness",
        "STREAM RELIABILITY / CORRECTNESS",
        "Exactly once, even through crashes",
        "Every number on this page is checked against the ground truth the replay was generated with.",
        body,
    )


def performance_page() -> str:
    load = json.loads((RESULTS / "loadtest.json").read_text())
    athena = json.loads((RESULTS / "athena_vs_trino.json").read_text())
    after = json.loads((RESULTS / "athena_vs_trino_after_maintenance.json").read_text())
    maint = json.loads((RESULTS / "maintenance_aws.json").read_text())
    sustained = max(r["target_rate"] for r in load if r["lag_peak"] < 50_000)
    p95 = next(r for r in load if r["target_rate"] == sustained)["freshness_p95_s"]
    kpis = static_kpis([
        ("Sustained throughput", f"{sustained // 1000}k events/s", "every event in bronze at every step", "good"),
        ("Freshness p95 at that load", f"{p95:.0f} s", "Kafka to queryable in Iceberg · SLO 120 s", "good"),
        ("Athena = Trino", f"{sum(r['equal'] for r in athena['checks'].values())} of {len(athena['checks'])}",
         "checks equal on the same S3 files", "good"),
        ("Athena scan after compaction", f"{after['athena_bytes_scanned'] / 1e6:.0f} MB",
         f"from {athena['athena_bytes_scanned'] / 1e6:.0f} MB for the same 9 queries", "good"),
    ])  # fmt: skip
    maint_table = table(["Table", "Files", "Size", "Snapshots"],
                        [[m["table"], f"{m['files'][0]} → {m['files'][1]}", f"{m['bytes'][0] / 1e6:.1f} → {m['bytes'][1] / 1e6:.1f} MB",
                          f"{m['snapshots'][0]} → {m['snapshots'][1]}"] for m in maint])  # fmt: skip

    def num(x: str) -> str:
        return f"{float(x):,.2f}" if "." in x else f"{int(x):,}"

    eq = table(
        ["Check", "Athena", "Trino"],
        [[k.replace("_", " "), num(v["athena"]), num(v["trino"])] for k, v in athena["checks"].items()],
    )
    body = (
        kpis
        + '<div class="grid">'
        + panel("Freshness by load", "Commit time of the snapshot holding each event minus its Kafka time; up to "
                "20k/s it sits at the 30 s checkpoint interval", chart("c_fresh", 260))
        + panel("Peak backlog by load", "Records the ingest job had not read yet: bounded up to 20k/s, growing above",
                chart("c_backlog", 260))
        + '</div><div class="grid">'
        + panel("Iceberg maintenance on AWS", "Compaction, snapshot expiry and orphan files (the maintenance DAG's code)",
                maint_table)
        + panel("Two engines, one set of files", "Athena (serverless, billed per byte) and Trino over S3 + Glue", eq)
        + "</div>"
    )  # fmt: skip
    return page(
        "performance",
        "STREAM RELIABILITY / PERFORMANCE",
        "Throughput, freshness and cost",
        "Load test steps on the local stack (Docker, 6 GB, parallelism 2); the AWS run of the same jobs below.",
        body,
        filters=False,
    )


def guide_page(generated: str) -> str:
    steps = [
        ("01 / INGEST", "Flink, exactly once", "Validates the contract, deduplicates and writes bronze and silver to Iceberg; Kafka offsets and Iceberg commits share one checkpoint."),
        ("02 / SCORE", "Seasonal detector", "A second Flink job scores every zone window against the baseline in force and publishes alerts."),
        ("03 / PROVE", "Airflow + checks", "Reconciliation, contract-driven data quality, maintenance, backfill and the monthly retrain, with lineage in Marquez."),
    ]  # fmt: skip
    cards = "".join(f'<div class="step"><small>{escape(k)}</small><b>{escape(t)}</b><span>{escape(x)}</span></div>'
                    for k, t, x in steps)  # fmt: skip
    terms = [
        ("Filters and cross-filtering", "Each page has its own filters. Clicking a bar filters the rest of the page; "
         "the clicked chart keeps its categories and highlights the selection. Click again to clear, Ctrl/⌘-click to add."),
        ("Ground truth", "The replay is real NYC taxi trips (September and October 2026, three days each) with known "
         "faults injected: late events, duplicates, contract violations and demand anomalies. Every check compares "
         "against that list, which the pipeline never reads."),
        ("Anomaly, incident, detected", "An anomaly is one injected zone-hour. An incident is a run of consecutive "
         "flagged windows of one zone and kind. An anomaly is detected when an incident of the same zone and kind "
         "overlaps its hour; an incident is true when it overlaps an injected anomaly."),
        ("Precision, recall, F1", "Precision: share of incidents that are real anomalies. Recall: share of injected "
         "anomalies caught. F1: their harmonic mean. Real data has real oddities (events, weather), which count as "
         "false here because they were not injected, so precision is a lower bound."),
        ("Seasonal detector", "z = (pickups − median × level) / spread, with median and spread per zone, day of week "
         "and 15-minute slot from the 13 weeks before the month, and level = the zone's pickups over the previous 24 "
         "hours divided by the baseline's. One threshold (3.5), tuned on September."),
        ("Baselines", "Static band: one band per zone from all its windows, no time of day. Rolling z-score: the "
         "zone's previous 24 hours, no history. Each has one threshold, tuned on September like the detector."),
        ("Time to alert", "End of the first flagged window that overlaps the anomaly hour, minus the hour's start, in "
         "event time. The watermark adds 2 minutes in the stream."),
        ("Too-late events", "An event more than an hour behind the latest event time already seen in its Kafka "
         "partition. The reference is kept in checkpointed state, so the decision is the same with or without "
         "crashes. These events are counted in silver.late_events, not silently dropped."),
        ("Freshness", "When an event became queryable: the commit time of the Iceberg snapshot that added its file, "
         "minus when Kafka received it. Commits happen at each checkpoint (30 s), which sets the floor."),
        ("Scope", f"Snapshot of the AWS tables (S3 + Glue) on {generated}; the load test ran on the local stack. "
         "Not live monitoring: Grafana is the live view."),
        ("Colors", "Violet is the detector that runs in the stream, gray what it is compared with, blue the data, "
         "amber late events, red rejected ones."),
    ]  # fmt: skip
    items = "".join(f"<details open><summary>{escape(t)}</summary><p>{escape(x)}</p></details>" for t, x in terms)
    body = (
        f'<article class="panel"><h3>Solution at a glance</h3><div class="steps">{cards}</div></article>'
        '<article class="panel"><h3>Definitions</h3>'
        '<input id="search" type="search" placeholder="Search definitions..." aria-label="Search definitions">'
        f'<div id="terms">{items}</div><p id="noterm" hidden>No definition matches.</p></article>'
    )
    return page(
        "guide",
        "KNOWLEDGE / METHODOLOGY",
        "Information & rules",
        "How the checks work, what each number means and how to use the filters.",
        body,
        filters=False,
    )


CSS = """*{box-sizing:border-box}
:root{--bg:#0d1117;--surface:#151b24;--border:#273140;--text:#e9eef5;--muted:#9aa6b6;--accent:#a78bfa;--ai:#a78bfa;--data:#5b9cf8;--mutedbar:#6b7686;--faint:#a3adbb;--warn:#e0a446;--bad:#f07a7a}
body.light{--bg:#f3f5f9;--surface:#fff;--border:#dbe1ea;--text:#141c28;--muted:#566275;--accent:#7c3aed;--ai:#7c3aed;--data:#2563eb;--mutedbar:#8a94a3;--faint:#c3cad5;--warn:#a96208;--bad:#c42b2b}
body{margin:0;background:var(--bg);color:var(--text);font:15px/1.5 Inter,system-ui,-apple-system,'Segoe UI',sans-serif;font-variant-numeric:tabular-nums}
aside{position:fixed;inset:0 auto 0 0;width:238px;background:var(--surface);border-right:1px solid var(--border);padding:25px 16px;display:flex;flex-direction:column;gap:12px;z-index:5}
.brand{font-size:19px;font-weight:750;line-height:1.2;margin:0 8px 24px}.brand small{display:block;font-size:11px;letter-spacing:2px;color:var(--accent);margin-top:10px}
nav{display:grid;gap:6px}
nav button,#theme{font:inherit;color:var(--muted);background:none;border:1px solid transparent;border-radius:7px;padding:12px;text-align:left;cursor:pointer}
nav button:hover,nav button.active,#theme:hover{background:var(--bg);color:var(--text);border-color:var(--border)}nav button.active{border-left:3px solid var(--accent)}
.bottom{margin-top:auto}.bottom small{line-height:1.6}
main{margin-left:238px;padding:28px 36px;max-width:1900px}
.top{display:flex;justify-content:space-between;align-items:center;border-bottom:1px solid var(--border);padding-bottom:16px;margin-bottom:28px;color:var(--muted);font-size:13px}
header{margin-bottom:18px}h1{font-size:34px;letter-spacing:-1.1px;margin:4px 0 6px}p{color:var(--muted);margin:0;font-size:14px}
.eyebrow{font-size:11px;letter-spacing:2px;color:var(--accent);font-weight:700}
.ai{border:1px solid var(--border);border-left:3px solid var(--ai);background:var(--surface);border-radius:10px;padding:12px 16px;margin-bottom:16px}
.ai>b{display:block;font-size:10.5px;letter-spacing:2px;text-transform:uppercase;color:var(--ai);margin-bottom:4px}.ai p{color:var(--text);font-size:14px}.ai p b{color:var(--ai);font-weight:650}
.filters{position:sticky;top:0;z-index:4;background:var(--bg);padding:10px 0 8px;margin-bottom:12px;border-bottom:1px solid var(--border)}
.controls{display:flex;flex-wrap:wrap;gap:8px;align-items:center}
.fl{position:relative;font-size:13px}.ddb{display:flex;gap:8px;align-items:center;font:inherit;font-size:13px;background:var(--surface);color:var(--text);border:1px solid var(--border);border-radius:7px;padding:7px 11px;cursor:pointer}
.ddb span{color:var(--muted)}.ddb b{font-weight:600}
.ddp{display:none;position:absolute;top:calc(100% + 4px);left:0;min-width:210px;max-height:320px;overflow:auto;background:var(--surface);border:1px solid var(--border);border-radius:8px;padding:6px;box-shadow:0 12px 32px rgba(0,0,0,.25);z-index:6}
.ddp.open{display:block}.opt{display:flex;gap:8px;align-items:center;width:100%;padding:6px 8px;border-radius:5px;cursor:pointer;color:var(--text);font:inherit;font-size:13px;background:none;border:0;text-align:left}
.opt:hover{background:var(--bg)}.opt.all{color:var(--accent);font-weight:600}.opt input{accent-color:var(--accent)}
.range{display:flex;gap:6px;align-items:center;background:var(--surface);border:1px solid var(--border);border-radius:7px;padding:4px 8px}.range span{color:var(--muted)}.range i{color:var(--muted);font-style:normal}
.range input{font:inherit;font-size:12.5px;color:var(--text);background:transparent;border:0;color-scheme:dark}body.light .range input{color-scheme:light}
.reset{font:inherit;font-size:13px;color:var(--muted);background:none;border:1px dashed var(--border);border-radius:7px;padding:7px 11px;cursor:pointer;margin-left:auto}.reset:hover{color:var(--text)}
.chips{display:flex;flex-wrap:wrap;gap:6px;margin-top:8px;min-height:24px;align-items:center}.hint{font-size:12px;color:var(--muted)}
.chip{display:inline-flex;gap:6px;align-items:center;font-size:12px;background:color-mix(in srgb,var(--accent) 14%,transparent);color:var(--text);border:1px solid color-mix(in srgb,var(--accent) 45%,transparent);border-radius:999px;padding:3px 4px 3px 10px}
.chip button{font:inherit;font-size:11px;color:var(--muted);background:none;border:0;cursor:pointer;padding:0 5px}.chip button:hover{color:var(--text)}
.kpis{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:16px;margin-bottom:16px}.kpis.k4{grid-template-columns:repeat(4,minmax(0,1fr))}
.kpi,.panel{background:var(--surface);border:1px solid var(--border);border-radius:12px;padding:20px 22px;min-width:0}
.kpi:first-child{border-top:3px solid var(--accent)}.kpi>span{font-weight:600;color:var(--muted);font-size:15px}
.kpi strong{display:block;font-size:clamp(28px,2.8vw,42px);letter-spacing:-1.5px;line-height:1.2;margin:10px 0}
.delta{font-size:14px;font-weight:650;margin-bottom:6px;color:var(--muted)}.good{color:var(--text)}.warn{color:var(--warn)}
small{color:var(--muted);font-size:12px}.spark{width:100%;height:44px;margin-top:12px;display:block}
.grid{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:16px;margin-bottom:16px}.panel{margin-bottom:16px}.grid .panel{margin:0}
h3{font-size:17px;margin:0 0 3px;letter-spacing:-.3px}.echart{width:100%;margin-top:12px}
.tablewrap{overflow:auto;margin-top:16px}table{border-collapse:collapse;width:100%;white-space:nowrap;font-size:13px}
th,td{padding:9px 8px;text-align:right;border-bottom:1px solid var(--border)}th{color:var(--muted);font-size:12px;background:var(--bg)}th:first-child,td:first-child{text-align:left}
.page[hidden]{display:none}table.left td,table.left th{text-align:left}
.navlabel{font-size:10.5px;letter-spacing:2px;color:var(--muted);font-weight:700;margin:14px 10px 2px}
.badge{border:1px solid var(--border);border-radius:5px;padding:3px 8px;font-size:10.5px;letter-spacing:1.5px;font-weight:700;color:var(--text);margin-right:10px}
.steps{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:12px;margin-top:18px}
.step{border:1px solid var(--border);border-radius:8px;padding:14px 16px;display:grid;gap:4px}.step b{font-size:15px}.step span{color:var(--muted);font-size:13px}
#search{width:100%;margin:18px 0 8px;padding:11px 12px;border:1px solid var(--border);border-radius:7px;background:var(--bg);color:var(--text);font:inherit;font-size:14px}
details{border-bottom:1px solid var(--border);padding:14px 0}details p{margin-top:8px;font-size:13.5px}
summary{cursor:pointer;font-weight:650;font-size:14px}summary::marker{color:var(--accent)}
@media(max-width:1200px){.kpis.k4{grid-template-columns:repeat(2,minmax(0,1fr))}}
@media(max-width:1000px){aside{width:190px}main{margin-left:190px;padding:24px}.grid,.steps{grid-template-columns:1fr}.kpi{padding:16px}}
@media(max-width:720px){aside{position:static;width:auto;padding:14px}.brand{margin:0}.brand small{display:none}nav{display:flex;overflow:auto}nav button{white-space:nowrap}.bottom,.navlabel{display:none}main{margin:0;padding:16px}.kpis,.kpis.k4{grid-template-columns:1fr}.top{margin-bottom:16px}h1{font-size:28px}.reset{margin-left:0}}"""

BOOT = """const SPEC=makeSpec(DATA,ReportEngine.core);const app=ReportEngine.mount(DATA,SPEC);
const buttons=[...document.querySelectorAll("[data-page]")];
function show(id){document.querySelectorAll(".page").forEach(p=>p.hidden=p.id!==id);buttons.forEach(b=>{b.classList.toggle("active",b.dataset.page===id);b.setAttribute("aria-current",b.dataset.page===id?"page":"false")});if(SPEC.pages[id])app.show(id);scrollTo(0,0)}
buttons.forEach(b=>b.onclick=()=>show(b.dataset.page));
const q=new URLSearchParams(location.search);
const t=document.querySelector("#theme");
function label(){t.textContent=document.body.classList.contains("light")?"☾  Dark mode":"☼  Light mode"}
if(q.get("theme")==="light")document.body.classList.add("light");label();
t.onclick=()=>{document.body.classList.toggle("light");label();app.renderAll()};
show(q.get("page")||"anomalies");
const s=document.querySelector("#search");
s.oninput=()=>{const v=s.value.trim().toLowerCase();let n=0;
document.querySelectorAll("#terms details").forEach(e=>{const hit=e.textContent.toLowerCase().includes(v);e.hidden=!hit;n+=hit});
document.querySelector("#noterm").hidden=n>0};"""

CHECK = """const {core}=require(process.argv[2]);const {makeSpec}=require(process.argv[3]);
const DATA=JSON.parse(require("fs").readFileSync(process.argv[4],"utf8"));const SPEC=makeSpec(DATA,core);const out={};
for(const [pid,page] of Object.entries(SPEC.pages)){const st=core.defaults(page);
for(const k of page.kpis||[])out[k.id]=k.compute(core.getter(DATA,page,st,k),core).raw}
process.stdout.write(JSON.stringify(out));"""


def default_view(data: dict) -> dict:
    """Run the page's own JavaScript in Node on the default filters and return every KPI's raw values."""
    with tempfile.TemporaryDirectory() as tmp:
        data_path, check = Path(tmp) / "data.json", Path(tmp) / "check.js"
        data_path.write_text(json.dumps(data))
        check.write_text(CHECK)
        out = subprocess.run(["node", str(check), str(ENGINE), str(SPEC), str(data_path)],
                             capture_output=True, text=True, check=True).stdout  # fmt: skip
    return json.loads(out)


def mismatches(view: dict, expected: dict) -> list[str]:
    test = {m: expected[(A.TEST, m)] for m in A.GRIDS}
    want = {
        ("k_f1", m): test[m]["f1"] for m in A.GRIDS
    } | {("k_recall", "seasonal"): test["seasonal"]["recall"], ("k_precision", "seasonal"): test["seasonal"]["precision"],
         ("k_delay", "seasonal"): test["seasonal"]["median_delay_minutes"]}  # fmt: skip
    bad = []
    for (kpi, key), v in want.items():
        got = view.get(kpi, {}).get(key)
        if got is None or abs(got - v) > 5e-5:  # the evaluation rounds to 4 decimals
            bad.append(f"{kpi}.{key}: page {got} vs evaluation {v}")
    return bad


def render(data: dict, c: dict, generated: str) -> str:
    def buttons(items):
        return "".join(f'<button data-page="{p}">{icon} &nbsp; {label}</button>' for p, icon, label in items)

    nav = (
        '<div class="navlabel">STREAM</div>'
        + buttons([("anomalies", "◇", "Demand anomalies"), ("correctness", "◫", "Correctness"), ("performance", "▤", "Performance & cost")])
        + '<div class="navlabel">KNOWLEDGE</div>' + buttons([("guide", "ⓘ", "Information & rules")])
    )  # fmt: skip
    payload = json.dumps(data, separators=(",", ":")).replace("</", "<\\/")
    return (
        '<!doctype html><html lang="en"><head><meta charset="utf-8">'
        '<meta name="viewport" content="width=device-width,initial-scale=1">'
        f"<title>Mobility Streaming Lakehouse | Stream Reliability</title><style>{CSS}</style></head><body>"
        '<aside><div class="brand">◈ &nbsp;Mobility<br>Streaming Lakehouse<small>STREAM RELIABILITY</small></div>'
        f'<nav>{nav}</nav><div class="bottom"><small>Flink · Iceberg on S3 + Glue<br>Snapshot of {generated}</small>'
        "</div></aside><main>"
        f'<div class="top"><span><span class="badge">EVALUATION SNAPSHOT</span>{generated} · Not live monitoring</span>'
        '<button id="theme"></button></div>'
        f"{anomalies_page()}{correctness_page(c)}{performance_page()}{guide_page(generated)}</main>"
        f"<script>{ECHARTS.read_text()}</script><script>{ENGINE.read_text()}</script><script>{SPEC.read_text()}</script>"
        f"<script>const DATA={payload};</script><script>{BOOT}</script></body></html>\n"
    )


def main() -> None:
    if os.environ.get("MOBILITY_CATALOG") != "aws":
        raise SystemExit("set MOBILITY_CATALOG=aws: the report reads the AWS tables")
    z = zones()
    anom, inc, expected = anomaly_data(z)
    c = correctness_data()
    load = pd.DataFrame([{"rate": r["target_rate"], "sent": r["achieved_send_rate"], "p50": r["freshness_p50_s"],
                          "p95": r["freshness_p95_s"],
                          "p99": r["freshness_p99_s"], "lag": r["lag_peak"]}
                         for r in json.loads((RESULTS / "loadtest.json").read_text())])  # fmt: skip
    data = {
        "datasets": {"anom": columnar(anom), "inc": columnar(inc), "demand": columnar(demand_data(z)),
                     "late": columnar(c["late"]), "dlq": columnar(c["dlq"]), "load": columnar(load)},
        "static": {"boroughs": sorted(anom["borough"].dropna().unique().tolist()),
                   "late_labels": {str(k): v for k, v in LATE_LABELS.items()}},
    }  # fmt: skip
    bad = mismatches(default_view(data), expected)
    if bad:
        raise SystemExit("default view does not reproduce the evaluation:\n  " + "\n  ".join(bad))
    generated = datetime.now(UTC).strftime("%b %d, %Y").replace(" 0", " ")
    OUT.write_text(render(data, c, generated))
    print(f"wrote {OUT} ({OUT.stat().st_size / 1e6:.1f} MB); default view = evaluation on all KPIs")


if __name__ == "__main__":
    main()
