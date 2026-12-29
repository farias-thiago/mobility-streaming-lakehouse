"""Submit the Flink SQL jobs and run Trino SQL against the local stack.

    python -m mobility_lakehouse.flink ddl                                # Iceberg schemas and tables
    python -m mobility_lakehouse.flink submit 10_ingest                   # render flink/sql/10_ingest.sql, start it
    python -m mobility_lakehouse.flink jobs                               # jobs and their state
    python -m mobility_lakehouse.flink stop ingest-trip-events            # stop with a savepoint (path saved)
    python -m mobility_lakehouse.flink submit 10_ingest --from-savepoint  # resume where it stopped

Stopping with a savepoint and resuming from it is how a job survives a config change or an upgrade without
reprocessing: the Kafka offsets and the deduplication state travel in the savepoint.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SQL = ROOT / "flink" / "sql"
COMPOSE = ["docker", "compose", "--env-file", str(ROOT / ".env"), "-f", str(ROOT / "docker" / "compose.yaml")]
if os.environ.get("MOBILITY_CATALOG", "local") == "aws":  # the same stack, with the AWS layer (make up-aws)
    COMPOSE[4:4] = ["--env-file", str(ROOT / "terraform" / "runner.env")]
    COMPOSE += ["-f", str(ROOT / "docker" / "compose.aws.yaml")]
FLINK_REST = "http://localhost:8081"
SAVEPOINTS = ROOT / "data" / "flink_savepoints.json"


def _env(name: str) -> str:
    for line in (ROOT / ".env").read_text().splitlines():
        if line.startswith(f"{name}="):
            return line.split("=", 1)[1].strip()
    raise KeyError(f"{name} is not set in .env")


def render(name: str) -> str:
    """Fill the job template: the contract's Avro schema, the features DB password and the anomaly model."""
    text = (SQL / f"{name}.sql").read_text()
    avsc = json.dumps(json.loads((ROOT / "contracts" / "trip_event.avsc").read_text()), separators=(",", ":"))
    model = json.loads((ROOT / "anomaly" / "model.json").read_text())
    values = {
        "TRIP_EVENT_AVSC": avsc.replace("'", "''"),
        "FEATURES_DB_PASSWORD": _env("LOCAL_CATALOG_DB_PASSWORD").replace("'", "''"),
        "ANOMALY_THRESHOLD": repr(float(model["threshold"])),
        "ANOMALY_MIN_MEDIAN": repr(float(model["min_median"])),
    }
    # comments go first: the SQL client's statement splitter is not comment-aware, and a resume (a SET line before
    # the script) hung forever in it; a filled placeholder must never land in a comment either
    text = "\n".join(line for line in text.splitlines() if not line.lstrip().startswith("--"))
    for key, value in values.items():
        text = text.replace("{{" + key + "}}", value)
    return text


def pipeline_name(job_sql: str) -> str:
    return next(line.split("'")[3] for line in job_sql.splitlines() if line.startswith("SET 'pipeline.name'"))


def _rest(method: str, path: str, body: dict | None = None) -> dict:
    data = json.dumps(body).encode() if body else None
    req = urllib.request.Request(f"{FLINK_REST}{path}", method=method, data=data)
    req.add_header("Content-Type", "application/json")
    with urllib.request.urlopen(req) as r:
        return json.load(r)


def jobs() -> list[dict]:
    return [{k: j[k] for k in ("jid", "name", "state")} for j in _rest("GET", "/jobs/overview")["jobs"]]


def stop(pipeline: str) -> str:
    """Stop the running job with this name, taking a savepoint; remember its path for the next submit."""
    jid = next((j["jid"] for j in jobs() if j["name"] == pipeline and j["state"] == "RUNNING"), None)
    if jid is None:  # e.g. RESTARTING after a crash: the caller may retry
        raise RuntimeError(f"no RUNNING job named {pipeline}")
    body = {"targetDirectory": "s3://warehouse/flink/savepoints", "drain": False}
    trigger = _rest("POST", f"/jobs/{jid}/stop", body)
    for _ in range(120):
        status = _rest("GET", f"/jobs/{jid}/savepoints/{trigger['request-id']}")
        if status["status"]["id"] == "COMPLETED":
            op = status["operation"]
            if "failure-cause" in op:
                raise RuntimeError(op["failure-cause"])
            saved = json.loads(SAVEPOINTS.read_text()) if SAVEPOINTS.exists() else {}
            saved[pipeline] = op["location"]
            SAVEPOINTS.parent.mkdir(parents=True, exist_ok=True)
            SAVEPOINTS.write_text(json.dumps(saved, indent=2) + "\n")
            return op["location"]
        time.sleep(2)
    raise TimeoutError("savepoint did not complete in 4 minutes")


def on_aws() -> bool:
    """MOBILITY_CATALOG=aws: the Iceberg tables live on Amazon S3 with the Glue catalog instead of the local stack."""
    return os.environ.get("MOBILITY_CATALOG", "local") == "aws"


def catalog_init() -> str:
    if not on_aws():
        return (SQL / "00_catalog.sql").read_text()
    env = dict(line.split("=", 1) for line in (ROOT / "terraform" / "runner.env").read_text().split())
    return (SQL / "00_catalog_aws.sql").read_text().replace("{{MOBILITY_AWS_BUCKET}}", env["MOBILITY_AWS_BUCKET"])


def submit(name: str, from_savepoint: bool = False) -> str:
    job = render(name)
    if from_savepoint:
        path = json.loads(SAVEPOINTS.read_text())[pipeline_name(job)]
        job = f"SET 'execution.savepoint.path' = '{path}';\n" + job
    for path, body in [("/tmp/00_catalog.sql", catalog_init()), (f"/tmp/{name}.sql", job)]:
        subprocess.run([*COMPOSE, "exec", "-T", "jobmanager", "sh", "-c", f"cat > {path}"], input=body.encode(),
                       check=True)  # fmt: skip
    out = subprocess.run(
        [*COMPOSE, "exec", "-T", "jobmanager", "./bin/sql-client.sh", "-i", "/tmp/00_catalog.sql", "-f",
         f"/tmp/{name}.sql"],
        capture_output=True, text=True,
    )  # fmt: skip
    if out.returncode or "[ERROR]" in out.stdout:
        raise RuntimeError(out.stdout[-4000:] + out.stderr[-2000:])
    return out.stdout


def trino(sql: str) -> list[tuple]:
    import trino as trino_client  # noqa: PLC0415

    conn = trino_client.dbapi.connect(  # MOBILITY_TRINO_HOST: the trino service, when this runs inside Airflow
        host=os.environ.get("MOBILITY_TRINO_HOST", "localhost"),
        port=8080,
        user="mobility",
        catalog="aws" if on_aws() else "iceberg",
        request_timeout=300,
    )
    if on_aws():  # our SQL names the local catalog; on AWS the same tables sit in Trino's `aws` catalog
        sql = sql.replace("iceberg.", "aws.")
    cur = conn.cursor()
    rows: list[tuple] = []
    # drop comment lines first: a ';' inside a comment must not split a statement
    body = "\n".join(line for line in sql.splitlines() if not line.strip().startswith("--"))
    for statement in [s.strip() for s in body.split(";") if s.strip()]:
        cur.execute(statement)
        rows = cur.fetchall()
    return rows


def ddl() -> list[tuple]:
    """Create the Iceberg schemas and tables (trino/ddl.sql); return the tables that exist."""
    body = "\n".join(
        line for line in (ROOT / "trino" / "ddl.sql").read_text().splitlines() if not line.startswith("--")
    )
    trino(body)
    return trino("SELECT table_schema, table_name FROM iceberg.information_schema.tables "  # aws. on AWS
                 "WHERE table_schema IN ('bronze','silver','gold') ORDER BY 1, 2")  # fmt: skip


def main() -> None:
    a = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = a.add_subparsers(dest="cmd", required=True)
    sub.add_parser("ddl")
    s = sub.add_parser("submit")
    s.add_argument("job")
    s.add_argument("--from-savepoint", action="store_true")
    sub.add_parser("jobs")
    st = sub.add_parser("stop")
    st.add_argument("pipeline")
    args = a.parse_args()
    if args.cmd == "ddl":
        print("tables:", ddl())
    elif args.cmd == "submit":
        print(submit(args.job, args.from_savepoint)[-1500:])
    elif args.cmd == "stop":
        print("savepoint:", stop(args.pipeline))
    else:
        print(json.dumps(jobs(), indent=2))


if __name__ == "__main__":
    main()
