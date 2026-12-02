"""Run every state/local dashboard scraping pipeline in one task.

The pipeline code lives next to this file (`src/`, `projects/`, `scripts/`) and
is run as a subprocess so the scheduler never imports it. See AGENTS.md.
"""

import json
import os
import shutil
import subprocess
import sys
import tempfile
from datetime import date, datetime, timedelta
from pathlib import Path

from airflow.sdk import dag, task

import dags.common.core.constants as GLOBAL_CONST
from dags.delphi_stlt_dashboards.utils.lake_load import load_canonical
from dags.delphi_stlt_dashboards.utils.s3_state import pull_state, push_state

PIPELINE_ID = "delphi_stlt_dashboards"
CODE_DIR = Path(__file__).resolve().parent


@dag(
    dag_id=PIPELINE_ID,
    # Hourly while the CHHS source is flaky and the DAG is new. Unchanged data adds no lake version, so this
    # costs only a pull; go back to once a day (e.g. "0 14 * * *") once it has settled.
    schedule="0 * * * *",
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,
    # Manual runs can narrow to one state and/or source; empty means everything.
    params={"state": "", "source": ""},
    is_paused_upon_creation=False,
    tags=[GLOBAL_CONST.TAG_DATA_PIPELINE, PIPELINE_ID, GLOBAL_CONST.TAG_UNDER_CONSTRUCTION],
)
def stlt_dashboards():
    # One task on purpose: the pipelines work on local disk, which tasks on
    # different workers do not share.
    @task(execution_timeout=timedelta(hours=3))
    def run_pipelines(params: dict, dag_run=None):
        from airflow.providers.amazon.aws.hooks.s3 import S3Hook

        from dags.common.pipeline.ducklake.connection import (
            connect_lake,
            ensure_catalog_schema,
            lake_config_from_airflow,
        )
        from dags.common.pipeline.ducklake.tables import ensure_tables
        from dags.delphi_stlt_dashboards.utils.eastern import eastern_date

        # Folders and files are named by the Eastern date of the run (docs/STLT_DASHBOARDS_MIGRATION.md).
        as_of = eastern_date(dag_run.run_after).isoformat()
        hook = S3Hook(aws_conn_id=GLOBAL_CONST.AWS_CONN_ID)
        bucket = GLOBAL_CONST.AWS_S3_BUCKET
        data_dir = Path(tempfile.mkdtemp(prefix="stlt_dashboards_"))
        try:
            pull_state(hook, bucket, data_dir)
            failures_file = data_dir / "failures.json"
            cmd = [sys.executable, "scripts/run_all.py", "--no-fail-fast", "--as-of", as_of]
            cmd += ["--failures-file", str(failures_file)]
            for flag in ("state", "source"):
                if params.get(flag):
                    cmd += [f"--{flag}", params[flag]]
            result = subprocess.run(
                cmd,
                cwd=CODE_DIR,
                env={**os.environ, "FIFTYSTATE_DATA_DIR": str(data_dir)},
                check=False,
            )
            # Load whatever canonical files the run wrote, even if other pipelines failed.
            cfg = lake_config_from_airflow()
            ensure_catalog_schema(cfg)
            con = connect_lake(cfg, temp_directory=data_dir / "duckdb_spill")
            try:
                ensure_tables(con)
                load_canonical(con, data_dir, date.fromisoformat(as_of))
            finally:
                con.close()
            failures = (
                json.loads(failures_file.read_text()) if failures_file.exists() else ["(none recorded; see the log)"]
            )
        finally:
            push_state(hook, bucket, data_dir)
            shutil.rmtree(data_dir, ignore_errors=True)
        if result.returncode != 0:
            raise RuntimeError(f"run_all exited {result.returncode}. Failed pipelines:\n" + "\n".join(failures))

    run_pipelines()


stlt_dashboards()
