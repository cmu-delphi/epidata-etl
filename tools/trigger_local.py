# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "requests>=2.33.1",
#     "typer>=0.24.2",
#     "psycopg2-binary>=2.9.11",
# ]
# ///
"""Trigger DAG runs and compare versioning tables against a local Airflow/Postgres setup.

Commands:
  clean-run  kill everything, clear versioned state, then run (default for clean comparisons)
  run        trigger the DAG runs defined in RUNS
  snapshot   copy the postgres DB to a snapshot DB for later comparison
  compare    diff versioning tables between postgres (live) and snapshot
  kill       mark all active DAG runs as failed and terminate Postgres queries
  clear      drop _versioned schemas and pipeline_runs entries directly in Postgres

Try `uv run tools/trigger_local.py --help` for more usage instructions.
"""

from __future__ import annotations

import os
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests
import typer

_REPO_ROOT = Path(__file__).parent.parent
_DATA_DIR = _REPO_ROOT / "tests" / "data" / "full"

# ── Airflow connection ────────────────────────────────────────────────────────
_airflow_port = os.getenv("AIRFLOW__API__PORT", "8080")
AIRFLOW_HOST = os.getenv("AIRFLOW_HOST", f"localhost:{_airflow_port}")
BASE_URL = f"http://{AIRFLOW_HOST}"

# ── Postgres connection ───────────────────────────────────────────────────────
PG_HOST = os.getenv("PG_HOST", "127.0.0.1")
PG_PORT = int(os.getenv("PG_PORT", "5433"))
PG_USER = os.getenv("PG_USER", "postgres")
PG_PASSWORD = os.getenv("PG_PASSWORD", "postgres")
PG_DB = "postgres"
SNAPSHOT_SCHEMA = "snapshot"

# Airflow metadata DB — same creds, different port (default 5432).
AIRFLOW_PG_PORT = int(os.getenv("AIRFLOW_PG_PORT", "5432"))

# ── DAG run config ────────────────────────────────────────────────────────────


@dataclass
class DagRun:
    dag_id: str
    params: dict = field(default_factory=dict)
    logical_date: str | None = None  # ISO-8601; if None, uses current time


@dataclass
class Pipeline:
    id: str
    runs: list[DagRun] = field(default_factory=list)


COMMON_PARAMS = {
    "userid": "trigger_local",  # Backfill DAGs require userid with no default.
    "drop_temp_tables": False,  # Don't drop these, they're useful for debugging.
    "queue_throttle_assets": True,  # Throttle asset events.
    "max_concurrent_pipeline_runs": 10,  # Local Postgres handles this fine.
}
# Each Pipeline owns its DagRun list. Pipelines with no runs are still valid targets for
# drop/clear. The local data check skips a pipeline's runs if tests/data/full/<id>/ exists
# but contains no files — pipelines that fetch data remotely (e.g. claims_data via FTP) have
# no data dir and are gated separately.
PIPELINES: list[Pipeline] = [
    Pipeline(
        "claims_data",
        [
            # Triggers 1 Asset event: the single inpatient_adm delivery on
            # 2025-05-07 (a single-delivery day -- most days get 2 deliveries
            # per source, ~02:5x and ~14:5x CDT; verified via
            # `uv run tools/etl_utils.py sftp-list-date 2025-05-07`).
            DagRun(
                dag_id="claims_data_backfill_asset",
                params=COMMON_PARAMS
                | {
                    # outpatient disabled to halve regression runtime -- flip back to "both" to re-enable.
                    "source_filter": "inpatient_adm",
                    "start_date": "2025-05-07",
                    "end_date": "2025-05-08",
                },
            ),
            # Triggers 1 Asset event: the single inpatient_adm delivery on
            # 2025-05-11 (also single-delivery; the 24h window this
            # logical_date implies -- [2025-05-11T02:00Z, 2025-05-12T02:00Z] --
            # cleanly excludes the neighboring days' extra deliveries).
            DagRun(
                dag_id="claims_data_inpatient_adm_asset",
                # the inpatient-only DAG is used to halve regression runtime -- flip to
                # claims_data_outpatient_ov_asset (or the backfill DAG's source_filter) to cover outpatient.
                params=COMMON_PARAMS,
                logical_date="2025-05-12T00:00:00Z",
            ),
        ],
    ),
    Pipeline(
        "nhsn",
        [
            # Triggers 2 Asset events: nhsn/20260107/* and nhsn/20260109/*
            DagRun(
                dag_id="nhsn_backfill_asset",
                params=COMMON_PARAMS | {"start_date": "2026-01-07", "end_date": "2026-01-10"},
            ),
            # Triggers 1 Asset event from your latest snapshot in the lake
            DagRun(dag_id="nhsn_asset_ingestion", params=COMMON_PARAMS),
        ],
    ),
    Pipeline("fluview"),
    Pipeline("nndss"),
    Pipeline(
        "nssp",
        [
            # Triggers 1 Asset event: nssp/20260106/* (the 20260107 github file is
            # left out to trim runtime).
            DagRun(
                dag_id="nssp_backfill_asset",
                params=COMMON_PARAMS | {"start_date": "2026-01-06", "end_date": "2026-01-07"},
            ),
            # Triggers 1 Asset event from your latest socrata snapshot in the lake
            DagRun(dag_id="nssp_socrata_asset_ingestion", params=COMMON_PARAMS),
            # Triggers 1 Asset event from your latest github snapshot in the lake
            DagRun(dag_id="nssp_github_asset_ingestion", params=COMMON_PARAMS),
        ],
    ),
    Pipeline(
        "nwss",
        [
            # Triggers 12 Asset events (6 signals × 2 dates): nwss/20260306/* and nwss/20260313/*
            DagRun(
                dag_id="nwss_backfill_asset",
                params=COMMON_PARAMS | {"start_date": "2026-03-06", "end_date": "2026-03-14"},
            ),
            # Triggers 6 Asset events (one per signal) from your latest snapshot in the lake
            DagRun(dag_id="nwss_socrata_asset_ingestion", params=COMMON_PARAMS),
        ],
    ),
    Pipeline(
        "nwss_wval",
        [
            # Triggers 1 Asset event from your latest snapshot in the lake
            DagRun(dag_id="nwss_wval_socrata_asset_ingestion", params=COMMON_PARAMS),
        ],
    ),
    Pipeline(
        "pophive",
        [
            # Triggers 2 Asset events: pophive/20260107/* and pophive/20260123/*
            DagRun(
                dag_id="pophive_backfill_asset",
                params=COMMON_PARAMS | {"start_date": "2026-01-05", "end_date": "2026-01-25"},
            ),
            # Triggers 1 Asset event from your latest snapshot in the lake
            DagRun(dag_id="pophive_asset_ingestion", params=COMMON_PARAMS),
        ],
    ),
    Pipeline(
        "nrevss",
        [
            # Triggers 1 Asset event from your latest socrata snapshot in the lake
            DagRun(dag_id="nrevss_asset_ingestion", params=COMMON_PARAMS),
        ],
    ),
    Pipeline(
        "flusurv",
        [
            # Triggers 1 Asset event from your latest GRASP snapshot in the lake
            # (or a live fetch of every catchment if none is cached yet).
            DagRun(dag_id="flusurv_asset_ingestion", params=COMMON_PARAMS),
        ],
    ),
    Pipeline(
        "rvdss",
        [
            # Triggers 1 Asset event from your latest dashboard snapshot in the lake
            DagRun(dag_id="rvdss_asset_ingestion", params=COMMON_PARAMS),
        ],
    ),
    Pipeline(
        "nickel",
        [
            # Triggers 1 Asset event from your latest snapshot in the lake
            DagRun(dag_id="nickel_asset_ingestion", params=COMMON_PARAMS),
        ],
    ),
    Pipeline(
        "sleepcycle",
        [
            # Triggers 1 Asset event from your latest snapshot in the lake
            DagRun(dag_id="sleepcycle_asset_ingestion", params=COMMON_PARAMS),
        ],
    ),
    Pipeline("va_respiratory"),
    Pipeline(
        "quartz",
        [
            # Triggers 1 Asset event from your latest quartz-sars stash drop in the lake
            DagRun(dag_id="quartz_covid_asset_ingestion", params=COMMON_PARAMS),
            # Triggers 1 Asset event from your latest quartz-flu stash drop in the lake
            DagRun(dag_id="quartz_flu_asset_ingestion", params=COMMON_PARAMS),
        ],
    ),
]

PIPELINE_IDS = [p.id for p in PIPELINES]
_GEOMAP_RUN = DagRun(dag_id="geomap")
RUNS = [_GEOMAP_RUN] + [run for p in PIPELINES for run in p.runs]
_DAG_TO_PIPELINE: dict[str, Pipeline] = {run.dag_id: p for p in PIPELINES for run in p.runs}

# ── Versioning table config ───────────────────────────────────────────────────

BASE_KEYS = [
    "report_ts_nominal_start",
    "report_ts_nominal_end",
    "signal",
    "geo_type",
    "geo_value",
    "fill_method",
    "time_value",
]


@dataclass
class VersionedTable:
    qualified_name: str
    extra_keys: list[str] = field(default_factory=list)

    @property
    def keys(self) -> list[str]:
        return BASE_KEYS + self.extra_keys

    @property
    def snapshot_table(self) -> str:
        return self.qualified_name.replace(".", "_")

    @property
    def diff_qualified_name(self) -> str:
        return f"{SNAPSHOT_SCHEMA}.{self.snapshot_table}_diff"

    @property
    def snapshot_qualified_name(self) -> str:
        return f"{SNAPSHOT_SCHEMA}.{self.snapshot_table}"


# Maps pipeline_id to the Airflow asset URI used as the schedule trigger for its pipeline DAG.

VERSIONED_TABLES: list[VersionedTable] = [
    # outpatient runs are disabled in the claims DagRuns above -- re-enable together.
    # VersionedTable("claims_data_versioned.outpatient_ov"),
    VersionedTable("claims_data_versioned.inpatient_adm"),
    VersionedTable("nhsn_versioned.main"),
    VersionedTable("nssp_versioned.main"),
    VersionedTable("pophive_versioned.main", extra_keys=["age_group"]),
    VersionedTable("nwss_versioned.main", extra_keys=["nwss_source", "pcr_target", "sample_index"]),
    VersionedTable("nwss_wval_versioned.main"),
    VersionedTable("nrevss_versioned.main"),
    VersionedTable("flusurv_versioned.main"),
    VersionedTable("rvdss_versioned.main"),
    VersionedTable("nickel_versioned.main", extra_keys=["age_group"]),
    VersionedTable("sleepcycle_versioned.main"),
    VersionedTable("quartz_versioned.main"),
]

# ─────────────────────────────────────────────────────────────────────────────

app = typer.Typer(add_completion=False)


def _has_no_data(pipeline_id: str) -> bool:
    """True if tests/data/full/<pipeline_id>/ exists but contains no files.

    Pipelines that fetch data remotely (e.g. claims_data via FTP) have no data dir and are
    never skipped by this check — they're gated by their own credential check instead.
    """
    data_dir = _DATA_DIR / pipeline_id
    return data_dir.is_dir() and not any(f.is_file() for f in data_dir.rglob("*"))


# ── Airflow helpers ───────────────────────────────────────────────────────────

CLAIMS_FTP_CONN_ID = "ftp_delphi_default"
_CHECK_SCRIPT = f"""
from airflow.models.connection import Connection
from airflow import settings
session = settings.Session()
conn = session.query(Connection).filter(Connection.conn_id == '{CLAIMS_FTP_CONN_ID}').one_or_none()
print('default' if conn is None or 'replace_this' in (conn.get_password() or '') else 'custom')
session.close()
"""


def _scheduler_container() -> str:
    """Locate the running Airflow scheduler container by its Compose service label.

    Astro appends a hash to the Compose project, so container names aren't stable —
    the service label is. Mirrors the `_cid` recipe in the Justfile.
    """
    import subprocess

    result = subprocess.run(
        ["docker", "ps", "-qf", "label=com.docker.compose.service=scheduler", "-f", "name=delphi-etl"],
        capture_output=True,
        text=True,
    )
    containers = result.stdout.split()
    if result.returncode != 0 or not containers:
        typer.echo(
            "Could not find a running Airflow scheduler container "
            "(label com.docker.compose.service=scheduler, name match 'delphi-etl').\n"
            "Is the local Astro stack running? See the Justfile for start commands."
        )
        raise typer.Exit(1)
    return containers[0]


def _ftp_creds_status() -> str:
    """Return 'default' if the FTP connection still has the placeholder password, else 'custom'.

    Aborts with a message if the scheduler container is unreachable.
    """
    import subprocess

    container = _scheduler_container()
    result = subprocess.run(
        ["docker", "exec", container, "python", "-c", _CHECK_SCRIPT],
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        typer.echo(
            f"Could not check FTP credentials in scheduler container '{container}'.\n"
            f"docker stderr: {result.stderr.strip()}"
        )
        raise typer.Exit(1)
    return result.stdout.strip().splitlines()[-1]


def _get_token() -> str:
    resp = requests.post(
        f"{BASE_URL}/auth/token",
        headers={"Content-Type": "application/x-www-form-urlencoded"},
        data={"username": "admin", "password": "admin"},
    )
    resp.raise_for_status()
    return resp.json()["access_token"]


def _active_run_count(headers: dict) -> int:
    resp = requests.get(
        f"{BASE_URL}/api/v2/dags/~/dagRuns",
        headers=headers,
        params={"state": ["running", "queued"], "limit": 1},
    )
    resp.raise_for_status()
    return resp.json()["total_entries"]


def _wait_until_idle(headers: dict, group: str, poll_interval: int = 15) -> None:
    while True:
        active = _active_run_count(headers)
        if active == 0:
            break
        typer.echo(f"  [{group}] {active} run(s) still active, polling again in {poll_interval}s...")
        time.sleep(poll_interval)


def _auth_headers() -> dict:
    return {"Accept": "application/json", "Authorization": f"Bearer {_get_token()}"}


def _task_log_tail(headers: dict, dag_id: str, run_id: str, task_id: str, try_number: int, n: int = 15) -> list[str]:
    """Last error-ish lines of a task try's log, so failures are debuggable from
    this script's output without opening the UI. Prefers lines mentioning
    error/traceback/exception; falls back to the plain tail."""
    try:
        resp = requests.get(
            f"{BASE_URL}/api/v2/dags/{dag_id}/dagRuns/{run_id}/taskInstances/{task_id}/logs/{max(try_number, 1)}",
            headers=headers,
        )
        resp.raise_for_status()
        content = resp.json().get("content", [])
    except (requests.RequestException, ValueError):
        return ["(no log available)"]
    # The actual exception lives in the structured `error_detail` field of the
    # "Task failed with exception" event, not in any event's text -- surface
    # exc_type/exc_value from it first, they beat any text-tail heuristic.
    details = []
    for e in content:
        if isinstance(e, dict):
            for detail in e.get("error_detail") or []:
                details.append(f"{detail.get('exc_type', '?')}: {detail.get('exc_value', '?')}")
    if details:
        return details[-n:]
    events = [e.get("event", str(e)) if isinstance(e, dict) else str(e) for e in content]
    errors = [e for e in events if any(marker in e.lower() for marker in ("error", "traceback", "exception"))]
    return (errors or events)[-n:]


def _report_failed_runs(headers: dict, since: str) -> int:
    """Print every failed DAG run started at/after `since` (ISO-8601), with its
    failed task instances and a log tail per task. Returns the failure count so
    callers can bail before comparing garbage."""
    resp = requests.get(
        f"{BASE_URL}/api/v2/dags/~/dagRuns",
        headers=headers,
        params={"state": ["failed"], "start_date_gte": since, "limit": 100},
    )
    resp.raise_for_status()
    failed_runs = resp.json()["dag_runs"]
    for run in failed_runs:
        dag_id, run_id = run["dag_id"], run["dag_run_id"]
        typer.echo(f"\nFAILED: {dag_id} / {run_id}")
        typer.echo(f"  view : {BASE_URL}/dags/{dag_id}/runs/{run_id}")
        try:
            tis = requests.get(
                f"{BASE_URL}/api/v2/dags/{dag_id}/dagRuns/{run_id}/taskInstances",
                headers=headers,
                params={"state": ["failed"], "limit": 100},
            )
            tis.raise_for_status()
            for ti in tis.json()["task_instances"]:
                typer.echo(f"  task : {ti['task_id']} (try {ti['try_number']})")
                for line in _task_log_tail(headers, dag_id, run_id, ti["task_id"], ti["try_number"]):
                    typer.echo(f"    {line}")
        except (requests.RequestException, ValueError, KeyError) as e:
            typer.echo(f"  (could not fetch failed task details: {e})")
    return len(failed_runs)


def _report_run_durations(headers: dict, since: str, wall_seconds: float) -> None:
    """Print each session run's duration and the wall-clock total, so runtime
    regressions show up in `just regression-test` output (which runs this once
    per pass), not just output diffs."""
    try:
        resp = requests.get(
            f"{BASE_URL}/api/v2/dags/~/dagRuns",
            headers=headers,
            params={"start_date_gte": since, "limit": 100, "order_by": "start_date"},
        )
        resp.raise_for_status()
        dag_runs = resp.json()["dag_runs"]
    except (requests.RequestException, ValueError, KeyError) as e:
        typer.echo(f"(could not fetch run durations: {e})")
        return
    typer.echo("\nRun durations:")
    for run in dag_runs:
        if run.get("start_date") and run.get("end_date"):
            start = datetime.fromisoformat(run["start_date"])
            duration = str(datetime.fromisoformat(run["end_date"]) - start).split(".")[0]
        else:
            duration = "?"
        typer.echo(f"  {duration:>8}  [{run['state']}] {run['dag_id']} / {run['dag_run_id']}")
    typer.echo(f"  {str(timedelta(seconds=int(wall_seconds))):>8}  total wall clock")


def _unpause(dag_id: str, headers: dict) -> None:
    resp = requests.patch(
        f"{BASE_URL}/api/v2/dags/{dag_id}",
        headers=headers,
        json={"is_paused": False},
    )
    resp.raise_for_status()


def _trigger(dag_run: DagRun, headers: dict, offset_sec: int = 0) -> None:
    if dag_run.logical_date is not None:
        logical_date = dag_run.logical_date
    else:
        now = datetime.now(tz=timezone.utc) + timedelta(seconds=offset_sec)
        logical_date = now.strftime("%Y-%m-%dT%H:%M:%SZ")
    body: dict = {"logical_date": logical_date}
    if dag_run.params:
        body["conf"] = dag_run.params

    resp = requests.post(
        f"{BASE_URL}/api/v2/dags/{dag_run.dag_id}/dagRuns",
        headers=headers,
        json=body,
    )
    if resp.status_code == 409:
        typer.echo(f"  (already exists for logical_date={logical_date}, clearing and retrying)")
        existing = requests.get(
            f"{BASE_URL}/api/v2/dags/{dag_run.dag_id}/dagRuns",
            headers=headers,
            params={"logical_date": logical_date},
        )
        existing.raise_for_status()
        run_id = existing.json()["dag_runs"][0]["dag_run_id"]
        requests.delete(
            f"{BASE_URL}/api/v2/dags/{dag_run.dag_id}/dagRuns/{run_id}",
            headers=headers,
        ).raise_for_status()
        resp = requests.post(
            f"{BASE_URL}/api/v2/dags/{dag_run.dag_id}/dagRuns",
            headers=headers,
            json=body,
        )
    resp.raise_for_status()

    dag_run_id = resp.json().get("dag_run_id", "?")
    typer.echo(f"  dag_run_id : {dag_run_id}")
    typer.echo(f"  view       : {BASE_URL}/dags/{dag_run.dag_id}/runs/{dag_run_id}")


# ── Postgres helpers ──────────────────────────────────────────────────────────


def _kill_pg_queries() -> None:
    """Terminate all active (non-idle) queries on the data postgres, skipping self-introspection."""
    conn = _pg_connect(PG_DB)
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute("""
            SELECT pg_terminate_backend(pid), pid, left(query, 120)
            FROM pg_stat_activity
            WHERE state = 'active'
              AND pid != pg_backend_pid()
              AND query NOT LIKE '%%pg_stat_activity%%'
        """)
        rows = cur.fetchall()
        if not rows:
            typer.echo("  no active queries to kill")
        for _, pid, q in rows:
            typer.echo(f"  killed pid={pid}  {q}")
    conn.close()


def _pg_connect(dbname: str, port: int = PG_PORT, connect_timeout: int = 10):
    import psycopg2

    return psycopg2.connect(
        host=PG_HOST, port=port, user=PG_USER, password=PG_PASSWORD, dbname=dbname, connect_timeout=connect_timeout
    )


def _ensure_schemas(groups: set[str]) -> None:
    """Pre-create versioning schemas to avoid concurrent CREATE SCHEMA races at DAG startup."""
    conn = _pg_connect(PG_DB)
    conn.autocommit = True
    no_geomap = [g for g in groups if g != "geomap"]
    schemas = ["versioning"] + no_geomap + [f"{g}_versioned" for g in no_geomap]
    with conn.cursor() as cur:
        for schema in schemas:
            cur.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
            typer.echo(f"  schema: {schema}")
    conn.close()


def _geomap_crosswalk_exists() -> bool:
    """Return True if geomap.crosswalk_data has at least one row."""
    conn = _pg_connect(PG_DB)
    try:
        with conn.cursor() as cur:
            if not _table_exists(cur, "geomap.crosswalk_data"):
                return False
            cur.execute("SELECT EXISTS (SELECT 1 FROM geomap.crosswalk_data LIMIT 1)")
            return cur.fetchone()[0]
    finally:
        conn.close()


def _diff_sql(table: VersionedTable) -> str:
    """CTE that full-outer-joins the live table against the snapshot schema.

    Enum columns are cast to text for comparison since CREATE TABLE AS preserves
    the underlying type but enum OIDs can differ after a restore.
    """
    join_on = " AND ".join(f"COALESCE(l.{k}::text, '__NULL__') = COALESCE(r.{k}::text, '__NULL__')" for k in table.keys)
    coalesce_keys = ", ".join(f"COALESCE(l.{k}::text, r.{k}::text) AS {k}" for k in table.keys)
    return f"""
        diffs AS (
            SELECT
                {coalesce_keys},
                l.value AS live_value,
                r.value AS snap_value,
                CASE
                    WHEN l._present IS NULL THEN 'only_in_snapshot'
                    WHEN r._present IS NULL THEN 'only_in_live'
                    ELSE                        'value_changed'
                END AS diff_type
            FROM (SELECT *, TRUE AS _present FROM {table.qualified_name}) l
            FULL OUTER JOIN (SELECT *, TRUE AS _present FROM {table.snapshot_qualified_name}) r
              ON {join_on}
            -- _present is TRUE for real rows and NULL only from OUTER JOIN fill,
            -- so it unambiguously identifies unmatched rows regardless of nullable keys.
            -- NULL and NaN both mean "no value"; treat them as equivalent.
            WHERE l._present IS NULL
               OR r._present IS NULL
               OR ((l.value IS NULL OR l.value = 'NaN'::float) != (r.value IS NULL OR r.value = 'NaN'::float))
               OR (l.value IS NOT NULL AND r.value IS NOT NULL
                   AND l.value != 'NaN'::float AND r.value != 'NaN'::float
                   AND abs(l.value - r.value) > 1e-8)
        )
    """


def _table_exists(cur, qualified_name: str) -> bool:
    schema, table = qualified_name.split(".", 1)
    cur.execute(
        "SELECT EXISTS (SELECT FROM information_schema.tables WHERE table_schema = %s AND table_name = %s)",
        (schema, table),
    )
    return cur.fetchone()[0]


# ── Commands ──────────────────────────────────────────────────────────────────


@app.command("kill")
def _kill(
    pipeline: str | None = typer.Option(default=None, help="Substring filter on dag_id."),
    kill_dag_runs: bool = typer.Option(True, help="Mark active DAG runs as failed."),
    kill_postgres_queries: bool = typer.Option(True, help="Terminate active Postgres queries."),
) -> None:
    """Mark all running/queued DAG runs as failed and terminate active Postgres queries."""
    if kill_dag_runs:
        headers = _auth_headers()

        resp = requests.get(
            f"{BASE_URL}/api/v2/dags/~/dagRuns",
            headers=headers,
            params={"state": ["running", "queued"], "limit": 100},
        )
        resp.raise_for_status()
        runs = resp.json()["dag_runs"]
        if pipeline:
            runs = [r for r in runs if pipeline in r["dag_id"]]

        if not runs:
            typer.echo("No active DAG runs.")
        else:
            for run in runs:
                dag_id, run_id, state = run["dag_id"], run["dag_run_id"], run["state"]
                requests.patch(
                    f"{BASE_URL}/api/v2/dags/{dag_id}/dagRuns/{run_id}",
                    headers=headers,
                    json={"state": "failed"},
                ).raise_for_status()
                typer.echo(f"  killed [{state}] {dag_id} / {run_id}")

    if kill_postgres_queries:
        _kill_pg_queries()


@app.command()
def drop(pipeline: str = typer.Argument(default=None, help="Pipeline to drop (default: all)")) -> None:
    """Trigger drop_versioning_tables for one or all pipelines."""
    if pipeline is not None and pipeline not in PIPELINE_IDS:
        typer.echo(f"Unknown pipeline '{pipeline}'. Valid: {', '.join(PIPELINE_IDS)}")
        raise typer.Exit(1)

    targets = [pipeline] if pipeline else PIPELINE_IDS
    headers = _auth_headers()

    for i, pipeline_id in enumerate(targets):
        typer.echo(f"\ndrop_versioning_tables [{pipeline_id}]")
        _trigger(
            DagRun(
                "drop_versioning_tables",
                params={"pipeline_id": pipeline_id, "i_understand_this_is_destructive": True},
            ),
            headers,
            offset_sec=i,
        )


@app.command("clear")
def _clear(
    pipeline: str | None = typer.Option(default=None, help="Substring filter on pipeline (default: all)."),
    include_geomap: bool = typer.Option(False, help="Also drop the geomap schema (crosswalk tables)."),
) -> None:
    """Drop the _versioned schema(s) directly in Postgres."""
    targets = [p for p in PIPELINE_IDS if pipeline in p] if pipeline else PIPELINE_IDS
    if pipeline and not targets:
        typer.echo(f"No pipelines match '{pipeline}'. Valid: {', '.join(PIPELINE_IDS)}")
        raise typer.Exit(1)
    conn = _pg_connect(PG_DB)
    conn.autocommit = True
    with conn.cursor() as cur:
        for pipeline_id in targets:
            schema = f"{pipeline_id}_versioned"
            cur.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
            typer.echo(f"  dropped {schema}")
            # pipeline_runs.dag_name stores the pipeline_id value
            cur.execute("DELETE FROM versioning.pipeline_runs WHERE dag_name = %s", (pipeline_id,))
            typer.echo(f"  cleared versioning.pipeline_runs for pipeline '{pipeline_id}'")
        cur.execute("TRUNCATE versioning.run_queue;")
        typer.echo("  cleared versioning.run_queue")
        if include_geomap:
            cur.execute("DROP SCHEMA IF EXISTS geomap CASCADE")
            typer.echo("  dropped geomap")
    conn.close()
    airflow_conn = _pg_connect(PG_DB, port=AIRFLOW_PG_PORT)
    airflow_conn.autocommit = True
    with airflow_conn.cursor() as cur:
        for pipeline_id in targets:
            cur.execute("DELETE FROM asset_event WHERE source_dag_id LIKE %s", (f"{pipeline_id}%",))
            typer.echo(f"  cleared asset_event for source_dag_id LIKE '{pipeline_id}%'")
    airflow_conn.close()
    typer.echo("Done.")


@app.command()
def clean_run(
    pipeline: str | None = typer.Option(default=None, help="Substring filter on pipeline/dag_id."),
    include_geomap: bool = typer.Option(False, help="Also drop the geomap schema (crosswalk tables)."),
    kill: bool = typer.Option(True, help="Skip kill step (DAG runs + Postgres queries)."),
    clear: bool = typer.Option(True, help="Skip clear step (versioned schemas + pipeline_runs)."),
) -> None:
    """Kill everything, clear versioned state (keeps snapshot), then run. The safe default for clean comparisons."""
    if kill:
        typer.echo("=== kill ===")
        _kill(pipeline=pipeline)
        typer.echo("")
    if clear:
        typer.echo("=== clear ===")
        _clear(pipeline=pipeline, include_geomap=include_geomap)
        typer.echo("")
    typer.echo("=== run ===")
    run(pipeline=pipeline)


@app.command()
def run(
    pipeline: str | None = typer.Option(default=None, help="Substring filter on pipeline/dag_id."),
) -> None:
    """Trigger the DAG runs defined in RUNS against a local Airflow deployment."""

    headers = _auth_headers()

    # Substring filter.
    if pipeline:
        runs = [r for r in RUNS if pipeline in r.dag_id]
        runs = [RUNS[0]] + runs  # Always include the geomap DAG run first to ensure the crosswalk tables are ready.
    else:
        runs = RUNS

    if _ftp_creds_status() == "default":
        typer.echo(
            f"Skipping claims_data runs: {CLAIMS_FTP_CONN_ID} still has the default placeholder password."
            " Set real FTP credentials in Airflow to enable claims ingestion."
        )
        runs = [r for r in runs if "claims_data" not in r.dag_id]

    for p in {
        _DAG_TO_PIPELINE[r.dag_id].id: _DAG_TO_PIPELINE[r.dag_id] for r in runs if r.dag_id in _DAG_TO_PIPELINE
    }.values():
        if _has_no_data(p.id):
            typer.echo(f"Skipping {p.id}: no files found in {(_DATA_DIR / p.id).relative_to(_REPO_ROOT)}")
            runs = [r for r in runs if r not in p.runs]

    active_pipeline_ids = {_DAG_TO_PIPELINE[r.dag_id].id for r in runs if r.dag_id in _DAG_TO_PIPELINE}

    # Pre-create schemas to avoid concurrent CREATE SCHEMA races at DAG startup.
    typer.echo("\nEnsuring schemas...")
    _ensure_schemas(active_pipeline_ids)

    # Unpause all DAGs that will be triggered plus their pipeline DAGs so
    # asset-triggered runs aren't dropped on arrival.
    for dag_id in sorted({r.dag_id for r in runs} | active_pipeline_ids):
        typer.echo(f"Unpausing: {dag_id}")
        _unpause(dag_id, headers)

    typer.echo("\nTriggering DAG runs. Take a break, this will take a while...")

    # Failure watermark: anything that starts after this and ends up failed
    # (including asset-triggered downstream pipeline runs) gets reported below.
    session_start = datetime.now(tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    wall_start = time.monotonic()

    # geomap must finish before downstream DAGs run since they depend on the crosswalk tables.
    # Everything else fires in parallel — queue_throttle_assets=True lets the run_queue serialize
    # downstream pipeline runs instead of polling here.
    geomap_runs = [r for r in runs if r.dag_id == "geomap"]
    other_runs = [r for r in runs if r.dag_id != "geomap"]

    if geomap_runs and _geomap_crosswalk_exists():
        typer.echo("\nSkipping geomap: crosswalk table already populated.")
    else:
        for dag_run in geomap_runs:
            typer.echo(f"\n{dag_run.dag_id}")
            _trigger(dag_run, headers)
            typer.echo(f"\nWaiting for {dag_run.dag_id} to finish before firing the rest...")
            _wait_until_idle(headers, dag_run.dag_id)
        if _report_failed_runs(headers, since=session_start):
            typer.echo("\ngeomap failed; not firing downstream runs.")
            raise typer.Exit(1)

    for dag_run in other_runs:
        typer.echo(f"\n{dag_run.dag_id}")
        _trigger(dag_run, headers)
        typer.echo("Waiting 10 seconds...")
        time.sleep(10)  # stagger starts so concurrent asset emits don't bundle

    if other_runs:
        typer.echo("\nWaiting for all triggered runs to finish...")
        _wait_until_idle(headers, "all")
        _report_run_durations(headers, since=session_start, wall_seconds=time.monotonic() - wall_start)
        # Exit nonzero so callers under `set -e` (e.g. `just regression-test`)
        # abort instead of snapshotting/comparing a broken run.
        if failed_count := _report_failed_runs(headers, since=session_start):
            typer.echo(f"\n{failed_count} DAG run(s) failed.")
            raise typer.Exit(1)


def _filter_versioned_tables(dag_id: str | None) -> list[VersionedTable]:
    """Substring-filter `VERSIONED_TABLES` by qualified_name. Exits if no match."""
    if not dag_id:
        return VERSIONED_TABLES
    tables = [t for t in VERSIONED_TABLES if dag_id in t.qualified_name]
    if not tables:
        valid = ", ".join(t.qualified_name for t in VERSIONED_TABLES)
        typer.echo(f"No versioned tables match '{dag_id}'. Valid: {valid}")
        raise typer.Exit(1)
    return tables


@app.command()
def snapshot(
    dag_id: str | None = typer.Option(default=None, help="Substring filter on versioned table qualified_name."),
) -> None:
    """Copy versioned tables into the snapshot schema for later comparison via `compare`.

    Without --dag-id, recreates the snapshot schema from scratch. With --dag-id, only the
    matching tables are (re)snapshotted; existing snapshots for other tables are preserved.
    """
    tables = _filter_versioned_tables(dag_id)
    conn = _pg_connect(PG_DB)
    conn.autocommit = True
    with conn.cursor() as cur:
        if dag_id is None:
            typer.echo(f"Dropping and recreating schema {SNAPSHOT_SCHEMA}...")
            cur.execute(f"DROP SCHEMA IF EXISTS {SNAPSHOT_SCHEMA} CASCADE")
            cur.execute(f"CREATE SCHEMA {SNAPSHOT_SCHEMA}")
        else:
            cur.execute(f"CREATE SCHEMA IF NOT EXISTS {SNAPSHOT_SCHEMA}")
        for table in tables:
            if not _table_exists(cur, table.qualified_name):
                typer.echo(f"  skipping {table.qualified_name} (does not exist)")
                continue
            typer.echo(f"  {table.qualified_name} -> {table.snapshot_qualified_name}")
            cur.execute(f"DROP TABLE IF EXISTS {table.snapshot_qualified_name}")
            cur.execute(f"CREATE TABLE {table.snapshot_qualified_name} AS SELECT * FROM {table.qualified_name}")
    conn.close()
    typer.echo("Done.")


@app.command()
def compare(
    dag_id: str | None = typer.Option(default=None, help="Substring filter on versioned table qualified_name."),
    verbose: bool = typer.Option(False, "-v", help="Print generated SQL for each table."),
) -> None:
    """Diff versioning tables between postgres (live) and snapshot."""
    tables = _filter_versioned_tables(dag_id)
    conn = _pg_connect(PG_DB)

    any_diff = False
    for table in tables:
        typer.echo(f"\n{table.qualified_name}")
        with conn.cursor() as cur:
            live_exists = _table_exists(cur, table.qualified_name)
            snap_exists = _table_exists(cur, table.snapshot_qualified_name)
        conn.commit()
        if not live_exists or not snap_exists:
            missing = []
            if not live_exists:
                missing.append("live table missing")
            if not snap_exists:
                missing.append("snapshot missing")
            typer.echo(f"  skipping ({', '.join(missing)})")
            continue
        cte = _diff_sql(table)
        if verbose:
            typer.echo(cte)
        col_names = table.keys + ["live_value", "snap_value", "diff_type"]
        try:
            with conn.cursor() as cur:
                cur.execute(f"DROP TABLE IF EXISTS {table.diff_qualified_name}")
                cur.execute(f"CREATE TABLE {table.diff_qualified_name} AS WITH {cte} SELECT * FROM diffs")
                cur.execute(f"SELECT diff_type, count(*) FROM {table.diff_qualified_name} GROUP BY 1 ORDER BY 1")
                summary = cur.fetchall()
                if summary:
                    cur.execute(f"SELECT * FROM {table.diff_qualified_name} LIMIT 5")
                    samples = cur.fetchall()
                else:
                    samples = []
            conn.commit()
        except Exception as e:
            conn.rollback()
            typer.echo(f"  [error] {e}")
            continue

        if not summary:
            typer.echo("  identical")
            continue

        any_diff = True
        for diff_type, count in summary:
            typer.echo(f"  {diff_type}: {count:,}")
        typer.echo(f"  diff table: {table.diff_qualified_name}")
        typer.echo("  sample:")
        for row in samples:
            typer.echo("    " + "  ".join(f"{k}={v}" for k, v in zip(col_names, row)))

    conn.close()
    if not any_diff:
        typer.echo("\nAll tables identical.")


if __name__ == "__main__":
    app()
