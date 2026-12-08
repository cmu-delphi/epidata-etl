#!/usr/bin/env python3
"""Run the state/local dashboard pipelines on this machine and load them into a local DuckLake.

The same steps as the `delphi_stlt_dashboards` DAG, without Airflow or S3: run `scripts/run_all.py`
with a persistent data directory (so raw archives, dedup baselines and validation history carry over
between runs with no S3 round trip), then load the canonical files the run wrote into the lake.

    uv run tools/stlt_local.py                       # every registered pipeline
    uv run tools/stlt_local.py --state ca            # one state
    uv run tools/stlt_local.py --load-only           # reload today's canonical files, no pulls

Layout under $STLT_LOCAL_DIR (default ~/stlt-local):
    fiftystate/   the pipelines' data directory (raw/, processed/, canonical/, validation/)
    lake/         the DuckLake's Parquet files (mounted read-only into the local cast-api)

The catalog is the Postgres started by cast-api's `just up-stlt-local`; override with
$STLT_LAKE_CATALOG (a DuckLake catalog string without the `ducklake:` prefix).
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from datetime import date
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO))

from dags.common.pipeline.ducklake.connection import LakeConfig, connect_lake, ensure_catalog_schema  # noqa: E402
from dags.common.pipeline.ducklake.tables import ensure_tables  # noqa: E402
from dags.delphi_stlt_dashboards.utils.eastern import eastern_date  # noqa: E402
from dags.delphi_stlt_dashboards.utils.lake_load import load_canonical  # noqa: E402

CODE_DIR = REPO / "dags" / "delphi_stlt_dashboards"
DEFAULT_CATALOG = "postgres:host=localhost port=5441 dbname=stlt_lake user=postgres password=postgres"


def local_dir() -> Path:
    return Path(os.environ.get("STLT_LOCAL_DIR", Path.home() / "stlt-local"))


def lake_config() -> LakeConfig:
    lake = local_dir() / "lake"
    lake.mkdir(parents=True, exist_ok=True)
    return LakeConfig(catalog=os.environ.get("STLT_LAKE_CATALOG", DEFAULT_CATALOG), data_path=f"{lake}/")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--state", help="only this state")
    parser.add_argument("--source", help="only this source")
    parser.add_argument("--as-of", help="run date (YYYY-MM-DD); default: today, Eastern")
    parser.add_argument("--load-only", action="store_true", help="skip the pulls; load the canonical files for --as-of")
    args = parser.parse_args()

    from datetime import datetime, timezone

    as_of = args.as_of or eastern_date(datetime.now(timezone.utc)).isoformat()
    data_dir = local_dir() / "fiftystate"
    data_dir.mkdir(parents=True, exist_ok=True)

    returncode, failures = 0, []
    if not args.load_only:
        failures_file = data_dir / "failures.json"
        failures_file.unlink(missing_ok=True)
        cmd = [sys.executable, "scripts/run_all.py", "--no-fail-fast", "--as-of", as_of]
        cmd += ["--failures-file", str(failures_file)]
        for flag in ("state", "source"):
            if getattr(args, flag):
                cmd += [f"--{flag}", getattr(args, flag)]
        returncode = subprocess.run(
            cmd, cwd=CODE_DIR, env={**os.environ, "FIFTYSTATE_DATA_DIR": str(data_dir)}, check=False
        ).returncode
        if failures_file.exists():
            failures = json.loads(failures_file.read_text())

    # Load whatever canonical files exist for the date, even if other pipelines failed.
    cfg = lake_config()
    ensure_catalog_schema(cfg)
    con = connect_lake(cfg, temp_directory=data_dir / "duckdb_spill")
    try:
        ensure_tables(con)
        loaded = load_canonical(con, data_dir, date.fromisoformat(as_of))
    finally:
        con.close()

    print(f"lake: loaded {len(loaded)} source(s) for {as_of}: {', '.join(loaded) or '(none new)'}")
    if returncode != 0:
        print(f"run_all exited {returncode}. Failed pipelines:\n" + "\n".join(map(str, failures)), file=sys.stderr)
    return returncode


if __name__ == "__main__":
    raise SystemExit(main())
