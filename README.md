# Mobility Streaming Lakehouse

[![CI](https://github.com/farias-thiago/mobility-streaming-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/farias-thiago/mobility-streaming-lakehouse/actions/workflows/ci.yml)
![Apache Flink](https://img.shields.io/badge/Apache%20Flink-2.1-E6526F?logo=apacheflink&logoColor=white)
![Apache Iceberg](https://img.shields.io/badge/Apache%20Iceberg-1.12-3F7BC8)
![Redpanda](https://img.shields.io/badge/Redpanda-Kafka%20API-E2401B)
![Airflow](https://img.shields.io/badge/Airflow-3.4-017CEE?logo=apacheairflow&logoColor=white)
![Terraform](https://img.shields.io/badge/Terraform-AWS-844FBA?logo=terraform&logoColor=white)

A streaming lakehouse on real NYC taxi trips. Trip events are replayed into Redpanda (Kafka API) with known faults
injected: late events, duplicates, contract violations and demand anomalies. Apache Flink writes them **exactly
once** into Apache Iceberg, a second Flink job scores every zone's demand for anomalies **inside the stream**, Airflow
proves and maintains the result, and Terraform runs the same tables on Amazon S3 with the Glue catalog and Athena.

**[Open the Stream Reliability report](https://thiagofarias.dev/reports/mobility-stream-reliability.html)**: anomalies,
correctness and performance, with filters, cross-filtering on click, tooltips and a light and a dark theme.

### At a glance

| | |
|---|---|
| **Exactly once** | 1,582,338 messages with 15,667 duplicates and 1,567 invalid: bronze holds the 1,565,104 valid events once each, through two TaskManager kills and a savepoint mid-stream, locally and on AWS |
| **Late data** | 9,391 events more than an hour late, exactly the injected ones, counted in a table rather than dropped; silver equals the ground truth in every one of 173,608 windows |
| **Streaming = batch** | a batch recompute of silver from bronze differs in 0 windows (an Airflow DAG checks it every hour) |
| **Anomalies in the stream** | October holdout F1 **58.6%** vs 30.3% and 23.0% for two baselines; every anomaly of +100% or more caught; median alert 45 minutes into the anomaly |
| **Performance** | 20k events/s sustained with p95 freshness of 28 s (Kafka to queryable in Iceberg); above that the backlog grows and the load test shows it |
| **AWS** | the same Flink jobs write Iceberg to S3 + Glue; Athena and Trino agree on 9 checks; Athena scanned 29 MB (about $0.00015), 17 MB after compaction |
| **Engineering** | contracts, Airflow DAGs with lineage, Grafana as code, Terraform with tflint, 25 unit tests and an evaluation gate in CI |

Every number above was measured on the data and checked against the ground truth the replay was generated with,
or against an independent engine. The things that did not go as planned are written down too.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/screenshots/report/anomalies-dark.png">
  <img src="docs/screenshots/report/anomalies-light.png" alt="Demand anomalies page of the Stream Reliability report">
</picture>

---

## Architecture

```mermaid
flowchart LR
    subgraph SRC["Replay"]
        TLC[("NYC TLC trips<br/>Sep + Oct 2026")]
        INJ["Fault injection<br/>+ ground truth"]
    end

    subgraph RP["Redpanda"]
        T["trip-events<br/>Avro + registry"]
        DLQ["dead-letter topic"]
        ZW["zone-windows"]
        AL["zone-alerts"]
    end

    subgraph FL["Apache Flink"]
        ING["ingest-trip-events<br/>contract · dedup · lateness"]
        SC["score-zone-demand<br/>seasonal z-score"]
    end

    subgraph ICE["Apache Iceberg (local REST catalog or S3 + Glue)"]
        B["bronze"]
        S["silver<br/>5-min windows"]
        G["gold<br/>scored windows"]
    end

    PG[("Postgres<br/>baseline")]
    AF["Airflow<br/>reconcile · DQ · maintain<br/>backfill · retrain"]
    Q["Trino · Athena"]
    MON["Prometheus · Grafana"]

    TLC --> INJ --> T --> ING
    ING --> B & S
    ING -. "broken contract" .-> DLQ
    ING --> ZW --> SC
    PG -- "lookup" --> SC
    SC --> G
    SC --> AL
    B & S & G --> Q
    AF --> Q
    AF -- "monthly" --> PG
    FL -.-> MON
```

Two Flink jobs, not one: a model change restarts only the scoring job, and Flink's planner handles two small jobs in
seconds where one job with every step took minutes and sometimes never finished (see below).

---

## Data and ground truth

Real trips from the [NYC TLC](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) yellow taxi records, the
first three days of September and October 2026 (777,248 trips after cleaning, two events each: started and ended).
`src/mobility_lakehouse/inject.py` turns them into the stream, seeded and labelled:

| Fault | Count | What must happen |
|---|---:|---|
| Duplicates | 15,667 | one copy in bronze |
| Contract violations | 1,567 (1,185 zone, 382 fare) | dead-letter topic and a rejected table, never bronze |
| Late, within an hour | 21,911 | counted in their window |
| Late, beyond an hour | 9,391 | counted in `silver.late_events`, kept out of the windows |
| Demand anomalies | 300 (150 spikes, 150 drops) | flagged by the detector |

The pipeline never reads this list; every check compares against it.

---

## Exactly once, through crashes

`python -m mobility_lakehouse.chaos` resets everything, starts both jobs, sends the replay at 8,000 events/s,
kills the TaskManager container twice with SIGKILL, stops the ingest job with a savepoint while events are still
arriving, resumes it and then checks:

| Check | Result |
|---|---|
| Bronze rows and distinct event ids | 1,565,104 and 1,565,104 = expected |
| Rejected rows and dead-letter topic, by rule | 1,185 / 382 in both = injected |
| Silver cells that differ from the ground truth | 0 of 173,608 windows |
| Too-late events | 9,391, exactly the injected ids |
| Batch recompute vs silver | 0 windows differ |
| Restores | one per crash; the savepoint taken mid-stream |

It passes on the local stack and on AWS (Iceberg on S3 with the Glue catalog).

**How**: Kafka offsets and Iceberg commits are part of the same checkpoint; duplicates are removed on `event_id`;
the dead-letter sink is transactional. An event is too late when it is more than an hour behind the latest event
time already seen in its Kafka partition, a running maximum kept in checkpointed state.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/screenshots/report/correctness-dark.png">
  <img src="docs/screenshots/report/correctness-light.png" alt="Correctness page of the Stream Reliability report">
</picture>

---

## Anomaly detection in the stream

The scoring job takes 1-hour zone windows that slide every 15 minutes and computes
`z = (pickups − median × level) / spread`:

- **median and spread** per zone, day of week and 15-minute slot, learned from the 13 weeks before the month (from
  raw TLC history, never the replay) and looked up in Postgres with a cached JDBC lookup join;
- **level** = the zone's pickups over the previous 24 hours divided by the baseline's, clipped to 0.5–2. It absorbs a
  seasonal shift the baseline has not caught up with yet.

Thresholds were tuned on **September** only; **October** is the holdout. Two simpler methods are tuned the same way.

| October holdout | Precision | Recall | F1 |
|---|---:|---:|---:|
| **Seasonal (runs in the stream)** | **59.7%** | **57.5%** | **58.6%** |
| Static band per zone | 34.7% | 26.8% | 30.3% |
| Rolling z-score, previous 24 h | 23.2% | 22.9% | 23.0% |

| Recall by anomaly size | Seasonal | Static | Rolling |
|---|---:|---:|---:|
| ≥ 100% of the zone-hour | **100%** | 72% | 62% |
| 50–100% | 52% | 13% | 12% |
| < 50% | 24% | 8% | 5% |

Drops are the hard case: the seasonal detector catches 33% of them and both baselines none. Precision is a lower
bound: real data has real oddities (events, weather) that count as false because they were not injected.

- **Parity**: the same Python code on the windows Flink emitted gives exactly the stream's alerts (0 mismatches,
  largest z difference 0.0)
- **CI gate**: `python -m mobility_lakehouse.anomaly gate` re-scores a frozen October sample and fails if F1 drops or
  if the detector stops beating both baselines; it failed as it should when I raised the threshold on purpose
- **Two runs**: F1 was 59.0% on the local run and 58.6% on the AWS run. The stream drops a few events that arrive
  after their window has closed, and which ones depends on timing (81,444 vs 81,429 windows)

---

## Airflow: proving and keeping the lakehouse

Five DAGs (`airflow/dags/mobility.py`) over tested logic in `mobility_lakehouse.ops`. Assets are the tables
themselves, so data quality runs after every recorded reconciliation, and OpenLineage reports every task's inputs and
outputs to Marquez.

| DAG | What it proves or does | Shown by |
|---|---|---|
| `reconcile_streaming_vs_batch` | silver = a batch recompute from bronze | 0 windows differ |
| `data_quality` | 8 bounds from the data contract (latency, dead-letter and late shares, rules, duplicates, coverage) | a bound tightened on purpose failed the DAG naming the check |
| `backfill_silver_day` | rebuilds one day of silver from bronze | 20% of a day deleted: reconciliation failed on 5,288 windows, the backfill brought it back to 0 |
| `iceberg_maintenance` | compaction, snapshot expiry, orphan files | silver 36 files to 1 (11.2 to 1.4 MB) on AWS, data unchanged |
| `retrain_baseline` | the month's baseline from the 13 weeks before it | rebuilt October identical to the one in use (difference 0.0) |

---

## Performance

`python -m mobility_lakehouse.loadtest` starts clean for each step, sends at a fixed rate and measures **freshness**:
the commit time of the Iceberg snapshot that added each event, minus when Kafka received it.

| Rate sent | Freshness p50 / p95 / p99 | Peak backlog | Bronze |
|---|---|---:|---|
| 5k/s | 15 / 28 / 30 s | 0 | exact |
| 10k/s | 14 / 28 / 30 s | 0 | exact |
| 20k/s | 13 / 29 / 30 s | 9,066 | exact |
| 39k/s | 29 / 78 / 81 s | 523,639 | exact |
| 41k/s (producer's maximum) | 41 / 125 / 127 s | 794,615 | exact |

Up to 20k events/s (parallelism 2 in a 6 GB Docker VM) freshness sits at the 30 s checkpoint interval, because Iceberg
commits on checkpoints; that interval is the knob. Above it the backlog grows and the 41k/s burst breaks the
2-minute SLO. No step lost an event.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/screenshots/grafana-dark.png">
  <img src="docs/screenshots/grafana-light.png" alt="Grafana dashboard during the load test">
</picture>

---

## AWS (Terraform)

`terraform/` creates an encrypted, versioned, private S3 bucket with lifecycle rules, Glue databases named like the
local schemas (so the job SQL runs unchanged), an Athena workgroup with a 1 GiB scan limit per query, a
least-privilege user for the local Flink and Trino, and a monthly budget with e-mail alerts. No MSK, no EMR: Flink
keeps running locally and writes to S3 + Glue (`make up-aws`, `MOBILITY_CATALOG=aws`).

- `plan` right after `apply` shows no changes; `fmt`, `validate` and tflint (AWS ruleset) run in CI
- The chaos test passes on AWS with the same numbers as locally
- Athena and Trino return the same 9 numbers from the same files (`python -m mobility_lakehouse.athena`)
- Cost: Athena scanned 29 MB for those queries (about $0.00015), 17 MB after compaction; S3 holds 57 MB

---

## What did not go as planned

- **Watermarks are not checkpointed.** Lateness first used `CURRENT_WATERMARK`; after each restore the replayed
  events met an empty watermark and 3,853 too-late events slipped into silver. The chaos test caught it; the
  reference is now a running maximum kept in checkpointed state.
- **A ground truth that asked the impossible.** 19 events were labelled late at the end of a replay block, where no
  later event arrives to show that they are late. The injector now keeps late events where traffic follows them.
- **SQLite catalog under concurrent commits.** The Iceberg REST fixture's SQLite failed with `SQLITE_BUSY` when two
  sinks committed at once; it runs on Postgres now.
- **A planner that never finished.** With scoring in the ingest job, Flink's planner took minutes and sometimes hung;
  a thread dump showed it simplifying the scoring expressions. Two jobs plan in 9–15 s, 10 times out of 10.
- **Four copies of the deduplication state.** The ingest plan holds one `Deduplicate` per sink branch, because
  column pruning makes the branches differ and Flink cannot reuse the sub-plan; the optimizer option meant for this
  breaks the lookup join. Measured and left open: the fix is a separate validate-and-dedup job.
- **Full checkpoints.** The first crash landed before any checkpoint completed because each one uploaded the whole
  state (94 MB, up to 72 s). Incremental RocksDB checkpoints fixed it, and the test now waits for a fresh checkpoint.
- **A summer baseline in October.** The first detector scored 12% precision on October: demand was 22% above the
  June–August baseline. Per-month baselines from the 13 weeks before and the level adjustment fixed it; a regression
  test keeps it fixed.
- **Memory.** Trino, Airflow, Grafana and SeaweedFS were all OOM-killed at some point; limits are set from
  measurements, and the monthly retrain reads TLC files in batches (peak 2.46 to 1.53 GB) with an identical result.
- **Root cannot assume a role**, so the local engines use a least-privilege IAM user; its key lives only in
  git-ignored local files.

---

## Repository layout

```
contracts/           Avro schema and data contract (rules, quality bounds)
docker/              compose stack, Flink and Airflow images, Grafana and Prometheus as code, AWS overlay
flink/sql/           10_ingest.sql, 20_score.sql, catalog init files (local and AWS)
src/mobility_lakehouse/
  events.py, inject.py, produce.py   TLC trips → events → faulty stream + ground truth → Redpanda
  flink.py, chaos.py, loadtest.py    submit jobs, chaos test, load test
  verify.py, ops.py                  ground-truth checks, reconciliation, DQ, maintenance, backfill
  anomaly.py, athena.py              detector, baselines, evaluation, gate; Athena vs Trino
airflow/dags/        the five DAGs
anomaly/             tuned model, evaluation record and frozen CI sample
trino/               DDL, reconciliation SQL, ops tables
terraform/           S3, Glue, Athena, IAM, budget
report/              build_report.py → the HTML report
docs/                results and screenshots
```

## How to run

```bash
make up && make up-query                                     # Redpanda, SeaweedFS, Iceberg REST, Flink, Trino
python -m mobility_lakehouse.produce prepare --days 3        # download TLC months, build the faulty replay
python -m mobility_lakehouse.anomaly baseline && python -m mobility_lakehouse.anomaly load
python -m mobility_lakehouse.chaos --crashes 2 --rate 8000   # both jobs, two crashes, savepoint, every check
python -m mobility_lakehouse.anomaly evaluate                # detector vs baselines, parity with the stream
python -m mobility_lakehouse.loadtest                        # throughput and freshness by rate
make up-airflow up-lineage                                   # DAGs on :8088, Marquez on :3001
```

AWS: `cd terraform && terraform apply`, then `make up-aws` and the same commands with `MOBILITY_CATALOG=aws`.

## Data credit

Trip records: [NYC Taxi & Limousine Commission](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page),
public data. Zone names: the TLC taxi zone lookup.
