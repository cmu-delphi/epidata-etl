# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "adbc-driver-postgresql>=1.13.0",
#     "altair>=5.5.0",
#     "jinja2>=3.1",
#     "marimo==0.23.9",
#     "polars>=1.0.0",
#     "psycopg2-binary>=2.9",
#     "pyarrow>=20.0",
#     "typer>=0.21.1",
# ]
# ///

"""Render a nowcast evaluation notebook without Airflow.

Connects directly to the local data-postgres (port 5433) and runs marimo
export html.

Run from the project root:

    uv run tools/render_nowcast_eval.py nhsn \\
        --start-date 2025-01-01 --end-date 2026-07-01

Output defaults to <project_root>/tmp/nowcast_eval/<pipeline>/.
"""

import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

import adbc_driver_postgresql.dbapi
import polars as pl
import psycopg2
import typer
from jinja2 import Environment
from psycopg2.extensions import make_dsn

app = typer.Typer()

DOW_TO_INT = {"Sun": 0, "Mon": 1, "Tue": 2, "Wed": 3, "Thu": 4, "Fri": 5, "Sat": 6}

_NHSN_GEO_TYPES = ["census_division", "census_region", "hhs", "nation", "state"]


class _Psycopg2HookAdapter:
    """Thin adapter so psycopg2 connections satisfy the hook interface used by
    ``assemble_evaluation_data`` (get_records / get_first / run)."""

    def __init__(self, conn, dsn: str):
        self._conn = conn
        self._dsn = dsn

    def get_polars_df(self, sql, parameters=None) -> pl.DataFrame:
        with self._conn.cursor() as cur:
            query = cur.mogrify(sql, parameters).decode()
        with adbc_driver_postgresql.dbapi.connect(self._dsn) as adbc_conn:
            return pl.read_database(query, adbc_conn)

    def get_records(self, sql, parameters=None):
        with self._conn.cursor() as cur:
            cur.execute(sql, parameters)
            return cur.fetchall()

    def get_first(self, sql, parameters=None):
        rows = self.get_records(sql, parameters)
        return rows[0] if rows else None

    def run(self, sql_or_list):
        stmts = [sql_or_list] if isinstance(sql_or_list, str) else sql_or_list
        with self._conn.cursor() as cur:
            for stmt in stmts:
                cur.execute(stmt)
        self._conn.commit()


def _expand_configs(configs: list[dict]) -> list[dict]:
    expanded = []
    for cfg in configs:
        if isinstance(cfg["signal"], list):
            for sig in cfg["signal"]:
                expanded.append({**cfg, "signal": sig})
        else:
            expanded.append(cfg)
    return expanded


@app.command()
def render(
    pipeline: str = typer.Argument(..., help="Pipeline ID (e.g. nhsn)"),
    start_date: str = typer.Option(..., help="Start origin date (YYYY-MM-DD)"),
    end_date: str = typer.Option(..., help="End origin date (YYYY-MM-DD)"),
    preferred_dow: str = typer.Option("Wed", help="Preferred day of week (Mon/Tue/Wed/Thu/Fri/Sat/Sun)"),
    geo_types: list[str] = typer.Option(
        None, "--geo-type", help="Geo type(s) to render (repeatable); defaults to all NHSN geo types"
    ),
    exclude_geo: list[str] = typer.Option(
        None, "--exclude-geo", help="geo_type:geo_value pairs to exclude (repeatable), e.g. --exclude-geo state:gu"
    ),
    output_dir: str = typer.Option(None, help="Directory to write HTML files; defaults to tmp/nowcast_eval/<pipeline>"),
    db_host: str = typer.Option("localhost", envvar="PGHOST"),
    db_port: int = typer.Option(5433, envvar="PGPORT"),
    db_user: str = typer.Option("postgres", envvar="PGUSER"),
    db_password: str = typer.Option("postgres", envvar="PGPASSWORD"),
    db_name: str = typer.Option("postgres", envvar="PGDATABASE"),
):
    import importlib
    from datetime import datetime, timezone

    project_root = str(Path(__file__).parent.parent)
    if project_root not in sys.path:
        sys.path.insert(0, project_root)

    from dags.common.pipeline.nowcast.assemble_evaluation import assemble_evaluation_data
    from dags.common.pipeline.nowcast.evaluation_dag import fill_method_filter
    from dags.common.pipeline.nowcast.registry import annotate_artifact_ids

    out_dir = Path(output_dir) if output_dir else Path(__file__).parent.parent / "tmp" / "nowcast_eval" / pipeline
    out_dir.mkdir(parents=True, exist_ok=True)

    try:
        eval_configs_mod = importlib.import_module(f"dags.delphi_{pipeline}.utils.nowcast_eval_configs")
        raw_configs = eval_configs_mod.EVAL_CONFIGS
        pipeline_exclude_geos = list(getattr(eval_configs_mod, "EXCLUDE_GEOS", []))
        pipeline_max_prediction_value: float | None = getattr(eval_configs_mod, "MAX_PREDICTION_VALUE", None)
        pipeline_coverage_horizons: list[int] | None = getattr(eval_configs_mod, "COVERAGE_HORIZONS", None)
        pipeline_max_latency_weeks: int | None = getattr(eval_configs_mod, "MAX_DATA_LATENCY_WEEKS", None)
    except ModuleNotFoundError:
        typer.echo(f"No eval configs found at dags.delphi_{pipeline}.utils.nowcast_eval_configs", err=True)
        raise typer.Exit(1)

    constants_mod = importlib.import_module(f"dags.delphi_{pipeline}.utils.constants")
    _fill_method_filter = fill_method_filter(getattr(constants_mod, "NOWCAST_FILL_METHODS", None))
    training_exclusions = getattr(constants_mod, "TRAINING_EXCLUSIONS", None)
    eval_configs = _expand_configs(raw_configs)
    dow_int = DOW_TO_INT[preferred_dow]
    nowcasts_schema = f"{pipeline}_nowcasts"
    versioned_schema = f"{pipeline}_versioned"
    versioned_table = "main"
    eval_signals = list({cfg["signal"] for cfg in eval_configs})
    _geo_types = geo_types if geo_types else _NHSN_GEO_TYPES
    _exclude_geos = pipeline_exclude_geos + [tuple(pair.split(":", 1)) for pair in (exclude_geo or [])]
    notebook_path = "include/nowcasting/evaluation_notebook.md"

    dsn = make_dsn(host=db_host, port=db_port, user=db_user, password=db_password, dbname=db_name)
    conn = psycopg2.connect(dsn)
    try:
        hook = _Psycopg2HookAdapter(conn, dsn)
        annotated_configs = annotate_artifact_ids(hook, eval_configs, preferred_dow, pipeline, training_exclusions)
        artifacts = [(cfg["model"], cfg["artifact_id"]) for cfg in annotated_configs if cfg["artifact_id"] is not None]
        typer.echo(f"Found {len(artifacts)} registered artifact(s)")

        versioning_tmpl = Path("include/sql/nowcasting/versioning_summary.sql").read_text()
        versioning_sql = (
            Environment()
            .from_string(versioning_tmpl)
            .render(
                params={
                    "versioned_schema": versioned_schema,
                    "versioned_table": versioned_table,
                    "signals": eval_signals,
                    "start_date": start_date,
                    "end_date": end_date,
                    "fill_method_filter": _fill_method_filter,
                }
            )
        )
        truth_query = (
            Path("include/sql/nowcasting/truth_query.sql")
            .read_text()
            .format(
                versioned_schema=versioned_schema,
                versioned_table=versioned_table,
                dow=dow_int,
                fill_method_filter=_fill_method_filter,
            )
        )

        typer.echo(f"Assembling data for {pipeline} {start_date}–{end_date} ({preferred_dow})")
        eval_data = assemble_evaluation_data(
            hook,
            nowcasts_schema=nowcasts_schema,
            versioned_schema=versioned_schema,
            versioned_table=versioned_table,
            dow_int=dow_int,
            start_date=start_date,
            end_date=end_date,
            artifacts=artifacts,
            annotated_configs=annotated_configs,
            eval_signals=eval_signals,
            exclude_geos=_exclude_geos,
            versioning_sql=versioning_sql,
            truth_query=truth_query,
            max_prediction_value=pipeline_max_prediction_value,
            fill_method_filter=_fill_method_filter,
            max_latency_weeks=pipeline_max_latency_weeks,
            exclusions=training_exclusions,
        )
    finally:
        conn.close()

    generated_at = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    all_signals = sorted({cfg["signal"] for cfg in eval_configs})

    with tempfile.TemporaryDirectory() as tmp_dir:
        tmp = Path(tmp_dir)

        for signal in all_signals:
            sig_scores = eval_data.scores.filter(pl.col("signal") == signal)
            sig_predictions = eval_data.predictions.filter(pl.col("signal") == signal)
            sig_context = eval_data.context_data.filter(pl.col("signal") == signal)
            sig_coverage = eval_data.coverage.filter(pl.col("signal") == signal)
            sig_versioning = eval_data.versioning.filter(pl.col("signal") == signal).drop("signal")

            sig_scores.write_parquet(tmp / f"scores_{signal}.parquet")
            sig_predictions.write_parquet(tmp / f"predictions_{signal}.parquet")
            sig_context.write_parquet(tmp / f"context_{signal}.parquet")
            sig_coverage.write_parquet(tmp / f"coverage_{signal}.parquet")
            sig_versioning.write_parquet(tmp / f"versioning_{signal}.parquet")
            eval_data.stale_keys.filter(pl.col("signal") == signal).write_parquet(tmp / f"stale_keys_{signal}.parquet")

            dags_root = str(Path(__file__).parent.parent / "dags")
            existing_pythonpath = os.environ.get("PYTHONPATH", "")
            merged_pythonpath = f"{dags_root}:{existing_pythonpath}" if existing_pythonpath else dags_root
            base_env = {
                **os.environ,
                "PYTHONPATH": merged_pythonpath,
                "NOWCAST_SCORES_PARQUET": str(tmp / f"scores_{signal}.parquet"),
                "NOWCAST_VERSIONING_PARQUET": str(tmp / f"versioning_{signal}.parquet"),
                "NOWCAST_PREDICTIONS_PARQUET": str(tmp / f"predictions_{signal}.parquet"),
                "NOWCAST_CONTEXT_PARQUET": str(tmp / f"context_{signal}.parquet"),
                "NOWCAST_COVERAGE_PARQUET": str(tmp / f"coverage_{signal}.parquet"),
                "NOWCAST_STALE_KEYS_PARQUET": str(tmp / f"stale_keys_{signal}.parquet"),
                "NOWCAST_SCORING_EXCLUSIONS": json.dumps(training_exclusions or []),
                "NOWCAST_PIPELINE_ID": pipeline,
                "NOWCAST_EVAL_CONFIGS": json.dumps(eval_data.annotated_configs),
                "NOWCAST_GENERATED_AT": generated_at,
                "NOWCAST_EXCLUDE_GEOS": json.dumps(list(_exclude_geos)),
                **(
                    {"NOWCAST_MAX_PREDICTION_VALUE": str(pipeline_max_prediction_value)}
                    if pipeline_max_prediction_value is not None
                    else {}
                ),
                **(
                    {"NOWCAST_COVERAGE_HORIZONS": json.dumps(pipeline_coverage_horizons)}
                    if pipeline_coverage_horizons is not None
                    else {}
                ),
                **(
                    {"NOWCAST_MAX_LATENCY_WEEKS": str(pipeline_max_latency_weeks)}
                    if pipeline_max_latency_weeks is not None
                    else {}
                ),
            }

            for geo_type in _geo_types:
                html_path = out_dir / f"{signal}_{start_date}_{end_date}_{preferred_dow}_{geo_type}.html"
                typer.echo(f"Rendering {signal} {geo_type} → {html_path}")
                result = subprocess.run(
                    ["python", "-m", "marimo", "export", "html", "--no-sandbox", notebook_path, "-o", str(html_path)],
                    capture_output=True,
                    text=True,
                    env={**base_env, "NOWCAST_GEO_TYPE": geo_type},
                )
                if result.returncode != 0:
                    typer.echo(result.stdout)
                    typer.echo(result.stderr, err=True)
                    raise typer.Exit(1)
                typer.echo(f"  ✓ {html_path}")

    _write_eval_index(out_dir, pipeline, generated_at)


def _write_eval_index(out_dir: Path, pipeline: str, generated_at: str) -> None:
    from dags.common.pipeline.nowcast.eval_index import generate_eval_index_html, parse_eval_filename

    entries = []
    for html_file in out_dir.glob("*.html"):
        if html_file.name == "index.html":
            continue
        meta = parse_eval_filename(html_file.name)
        if meta is None:
            continue
        mtime = html_file.stat().st_mtime
        from datetime import datetime, timezone

        updated = datetime.fromtimestamp(mtime, tz=timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
        entries.append({**meta, "updated": updated, "filename": html_file.name})

    index_path = out_dir / "index.html"
    index_path.write_text(generate_eval_index_html(entries, pipeline=pipeline, generated_at=generated_at))
    typer.echo(f"Wrote index → {index_path} ({len(entries)} entries)")


if __name__ == "__main__":
    app()
