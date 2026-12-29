"""Generate docker/grafana/dashboards/mobility.json, the dashboard Grafana provisions with the stack.

One colour per meaning: data = blue, AI scoring = violet, producer = grey, failures = red.
    python scripts/make_dashboard.py
"""

import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DS = {"type": "prometheus", "uid": "prometheus"}
BLUE, VIOLET, GREY, RED, AMBER = "#4f8ff7", "#a78bfa", "#9ca3af", "#f87171", "#f5b84b"
INGEST = 'job_name="ingest_trip_events"'
SCORE = 'job_name="score_zone_demand"'

panels, y = [], 0


def row(title):
    global y
    panels.append(
        {
            "type": "row",
            "title": title,
            "collapsed": False,
            "gridPos": {"h": 1, "w": 24, "x": 0, "y": y},
            "id": len(panels) + 1,
            "panels": [],
        }
    )
    y += 1


def ts(title, desc, targets, unit, x, w=8, h=8, stat=False):
    p = {
        "type": "stat" if stat else "timeseries",
        "title": title,
        "description": desc,
        "datasource": DS,
        "id": len(panels) + 1,
        "gridPos": {"h": h, "w": w, "x": x, "y": y},
        "targets": [
            {"datasource": DS, "expr": e, "legendFormat": leg, "refId": chr(65 + i)}
            for i, (e, leg, _) in enumerate(targets)
        ],
        "fieldConfig": {
            "defaults": {
                "unit": unit,
                "color": {"mode": "fixed", "fixedColor": targets[0][2]},
                "custom": {"lineWidth": 2, "fillOpacity": 8, "showPoints": "never", "spanNulls": True},
            },
            "overrides": [
                {
                    "matcher": {"id": "byName", "options": leg},
                    "properties": [{"id": "color", "value": {"mode": "fixed", "fixedColor": c}}],
                }
                for _, leg, c in targets
            ],
        },
        "options": {"legend": {"displayMode": "list", "placement": "bottom"}, "tooltip": {"mode": "multi"}},
    }
    if stat:  # neutral at 0, red from the first restart
        p["fieldConfig"] = {
            "defaults": {
                "unit": unit,
                "color": {"mode": "thresholds"},
                "thresholds": {
                    "mode": "absolute",
                    "steps": [{"color": GREY, "value": None}, {"color": RED, "value": 1}],
                },
            },
            "overrides": [],
        }
        p["options"] = {
            "reduceOptions": {"calcs": ["lastNotNull"]},
            "colorMode": "value",
            "graphMode": "area",
            "textMode": "value_and_name",
        }
    panels.append(p)


row("Stream")
ts(
    "Events per second",
    "Produced to the topic vs read by each Flink job.",
    [
        ('sum(rate(redpanda_kafka_max_offset{redpanda_topic="mobility.trip-events.v1"}[30s]))', "produced", GREY),
        (
            f'sum(flink_taskmanager_job_task_operator_numRecordsOutPerSecond{{{INGEST},operator_name=~"Source.*"}})',
            "ingest job",
            BLUE,
        ),
        (
            f'sum(flink_taskmanager_job_task_operator_numRecordsOutPerSecond{{{SCORE},operator_name=~"Source.*"}})',
            "scoring job (windows)",
            VIOLET,
        ),
    ],
    "ops",
    0,
)
ts(
    "Backlog (records not yet read)",
    "Kafka records each job's source has not read yet. A backlog that keeps growing means the load is above what the job sustains.",
    [
        (f"sum(flink_taskmanager_job_task_operator_pendingRecords{{{INGEST}}})", "ingest job", BLUE),
        (f"sum(flink_taskmanager_job_task_operator_pendingRecords{{{SCORE}}})", "scoring job", VIOLET),
    ],
    "short",
    8,
)
ts(
    "Rows written per second",
    "Into Iceberg (bronze, silver, late events and rejected rows together), the zone windows topic and the dead-letter topic.",
    [
        (
            f'sum(flink_taskmanager_job_task_operator_numRecordsInPerSecond{{{INGEST},operator_name="IcebergStreamWriter"}})',
            "Iceberg tables",
            BLUE,
        ),
        (
            f'sum(flink_taskmanager_job_task_operator_numRecordsInPerSecond{{{INGEST},operator_name=~"zone_windows.*Writer"}})',
            "zone windows",
            VIOLET,
        ),
        (
            f'sum(flink_taskmanager_job_task_operator_numRecordsInPerSecond{{{INGEST},operator_name=~"dead_letters.*Writer"}})',
            "dead letters",
            RED,
        ),
    ],
    "ops",
    16,
)
y += 8

row("Anomaly scoring")
ts(
    "Windows scored per second",
    "1-hour zone windows scored against the baseline (gold.zone_demand_1h).",
    [
        (
            f'sum(flink_taskmanager_job_task_operator_numRecordsInPerSecond{{{SCORE},operator_name="IcebergStreamWriter"}})',
            "scored windows",
            VIOLET,
        ),
    ],
    "ops",
    0,
    w=12,
)
ts(
    "Alerts per second",
    "Spikes and drops published to mobility.zone-alerts.v1.",
    [
        (
            f'sum(flink_taskmanager_job_task_operator_numRecordsInPerSecond{{{SCORE},operator_name=~"zone_alerts.*Writer"}})',
            "alerts",
            VIOLET,
        ),
    ],
    "ops",
    12,
    w=12,
)
y += 8

row("Reliability")
ts(
    "Checkpoint duration",
    "Exactly-once commits happen at each checkpoint, so this bounds how fresh Iceberg can be.",
    [
        (f"max(flink_jobmanager_job_lastCheckpointDuration{{{INGEST}}})", "ingest job", BLUE),
        (f"max(flink_jobmanager_job_lastCheckpointDuration{{{SCORE}}})", "scoring job", VIOLET),
    ],
    "ms",
    0,
)
ts(
    "Checkpoint size",
    "Incremental RocksDB checkpoints: the state that changed since the last one.",
    [
        (f"max(flink_jobmanager_job_lastCheckpointSize{{{INGEST}}})", "ingest job", BLUE),
        (f"max(flink_jobmanager_job_lastCheckpointSize{{{SCORE}}})", "scoring job", VIOLET),
    ],
    "bytes",
    8,
)
ts(
    "Restarts",
    "Job restarts since submission (a TaskManager crash shows up here).",
    [
        (f"max(flink_jobmanager_job_numRestarts{{{INGEST}}})", "ingest job", RED),
        (f"max(flink_jobmanager_job_numRestarts{{{SCORE}}})", "scoring job", AMBER),
    ],
    "short",
    16,
    stat=True,
)
y += 8

row("Resources")
ts(
    "TaskManager CPU",
    "JVM CPU load of the TaskManager.",
    [("max(flink_taskmanager_Status_JVM_CPU_Load)", "CPU", BLUE)],
    "percentunit",
    0,
    w=12,
)
ts(
    "TaskManager heap",
    "JVM heap used (RocksDB state lives off-heap).",
    [("max(flink_taskmanager_Status_JVM_Memory_Heap_Used)", "heap used", BLUE)],
    "bytes",
    12,
    w=12,
)

dash = {
    "uid": "mobility-stream",
    "title": "Mobility streaming lakehouse",
    "tags": ["flink", "redpanda", "iceberg"],
    "timezone": "browser",
    "refresh": "10s",
    "time": {"from": "now-30m", "to": "now"},
    "schemaVersion": 39,
    "editable": True,
    "panels": panels,
}
out = ROOT / "docker" / "grafana" / "dashboards" / "mobility.json"
out.parent.mkdir(parents=True, exist_ok=True)
out.write_text(json.dumps(dash, indent=2) + "\n")
print(out, len(panels))
