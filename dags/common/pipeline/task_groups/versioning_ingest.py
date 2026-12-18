"""Versioning ingest: register the run, load the latest table, then load the versioned table."""

import os
import time
from pathlib import Path

import structlog
from airflow.sdk.exceptions import AirflowFailException

from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi

logger = structlog.get_logger("versioning_ingest")

SQL_DIR = Path("include/sql/common/versioning")

_FLOAT_TYPES = ("DOUBLE PRECISION", "FLOAT", "FLOAT4", "FLOAT8", "REAL", "NUMERIC")


def value_changed_sql(
    old_alias: str, new_alias: str, value_columns: list, column_types: dict, value_tolerance: float
) -> str:
    """Return a SQL predicate that is TRUE when any value column changed.

    Float columns change when they differ by more than value_tolerance. NULL
    and NaN both mean "no value" and are equal to each other; this also avoids
    abs(NaN - NaN) > tolerance, which is always TRUE. Other columns use IS
    DISTINCT FROM.

    ingest-enrich.sql and latest.sql both use this predicate, so the latest
    table and the versioned table agree on which keys changed.
    """
    clauses = []
    for value_col in value_columns:
        old = f"{old_alias}.{value_col}"
        new = f"{new_alias}.{value_col}"
        if column_types[value_col].upper() in _FLOAT_TYPES:
            clauses.append(
                f"((({old} IS NULL OR {old} = 'NaN'::double precision)"
                f" != ({new} IS NULL OR {new} = 'NaN'::double precision))"
                f" OR ({old} IS NOT NULL AND {new} IS NOT NULL"
                f" AND {old} != 'NaN'::double precision AND {new} != 'NaN'::double precision"
                f" AND ABS({old} - {new}) > {value_tolerance}))"
            )
        else:
            clauses.append(f"({old} IS DISTINCT FROM {new})")
    return "(" + " OR ".join(clauses + ["FALSE"]) + ")"


def _check_versioning_ledger(pg_hook, params):
    """Guard against a stale versioning.pipeline_runs ledger before ingest runs.

    drop_versioning_tables can drop the versioned schema without clearing
    pipeline_runs, leaving orphaned rows. Those orphans make ingest-setup.sql's
    next_pipeline CTE return a non-NULL next_pipeline_ts, which forces
    ingest-insert.sql to write every row CLOSED, so the table ends up with zero
    open rows and updates silently stop forever. Detect that state here and fail
    loudly instead.

    Only runs at or after the incoming report_ts_nominal count: next_pipeline
    ignores older runs, so an older ledger entry with no rows (an issue whose
    sheet was empty) cannot close anything.
    """
    if params.get("allow_ledger_mismatch", False):
        logger.info("Skipping versioning ledger check (allow_ledger_mismatch=True)")
        return

    pipeline_run_schema = params["pipeline_run_schema"]
    dag_schema = params["dag_schema"]
    version_table_name = params["version_table_name"]
    versioned_table = f"{dag_schema}_versioned.{version_table_name}"

    exists = pg_hook.get_first(f"SELECT to_regclass('{versioned_table}')")
    if not exists or exists[0] is None:
        logger.info("Versioned table does not exist yet, skipping ledger check", table=versioned_table)
        return

    prior_runs, has_rows, has_open_rows = pg_hook.get_first(
        f"""
        SELECT
          (SELECT count(*) FROM {pipeline_run_schema}.pipeline_runs
             WHERE dag_name = %s AND version_table_name = %s
               AND report_ts_nominal >= %s::timestamp)                              AS prior_runs,
          EXISTS (SELECT 1 FROM {versioned_table})                                   AS has_rows,
          EXISTS (SELECT 1 FROM {versioned_table} WHERE report_ts_nominal_end IS NULL) AS has_open_rows
        """,
        parameters=(dag_schema, version_table_name, params["report_ts_nominal"]),
    )

    fix_hint = (
        f"Fix: run drop_versioning_tables with pipeline_id={dag_schema}, "
        f"version_table_name={version_table_name} (it clears pipeline_runs), or use the "
        "cleanup_pipeline_runs or sweep_unfinished_pipeline_runs DAG. Override with allow_ledger_mismatch=True."
    )

    if prior_runs > 0 and not has_rows:
        raise AirflowFailException(
            f"Versioning ledger mismatch for {versioned_table}: versioning.pipeline_runs has "
            f"{prior_runs} run(s) at or after this run's report_ts_nominal but the versioned table is empty. Those orphaned runs "
            "make next_pipeline_ts non-NULL, so every row would be inserted CLOSED and updates "
            f"would silently stop. {fix_hint}"
        )

    if has_rows and not has_open_rows:
        raise AirflowFailException(
            f"Versioning ledger mismatch for {versioned_table}: the table has rows but ZERO open "
            "rows (report_ts_nominal_end IS NULL). Every version chain is terminated, which means "
            "previous ingests closed rows against a phantom next_pipeline_ts from orphaned "
            f"pipeline_runs. The table needs rebuilding. {fix_hint}"
        )

    logger.info("Versioning ledger check passed", table=versioned_table, prior_runs=prior_runs)


def _run_transaction(pg_hook, steps: list[tuple[str, str]], report_ts_nominal: str, fetch_one: bool = False):
    """Run (name, sql) steps in one transaction, timing each, then commit.

    Returns the first row of the last step's result when fetch_one is set.
    """
    profile_mode = os.environ.get("VERSIONING_PROFILE_MODE", "False").lower() == "true"
    result = None
    conn = pg_hook.get_conn()
    try:
        with conn.cursor() as cursor:
            for name, sql in steps:
                start = time.perf_counter()
                if not profile_mode:
                    logger.info("Executing SQL", name=name, sql=sql)
                cursor.execute(sql)
                logger.info(
                    "SQL completed",
                    name=name,
                    duration_ms=(time.perf_counter() - start) * 1000,
                    rowcount=cursor.rowcount,
                    report_ts_nominal=report_ts_nominal,
                )
            if fetch_one:
                # psycopg3 keeps one result set per statement; the row we want is in the last.
                while cursor.nextset():
                    pass
                result = cursor.fetchone()
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
    return result


def run_versioning_ingest(pg_hook, params, context):
    """Run the versioning ingest in four transactions, each committed on its own.

    0. Clean up after earlier runs of this table that never finished, with
       reconcile-dead-runs.sql (see below).
    1. Register the run with ingest-setup.sql. Committing it releases the shared
       advisory lock in ingest-setup.sql before the bulk work begins. A failure
       later leaves the row behind with finished_at NULL.
    2. In-order runs only: upsert the latest table with latest.sql. This is fast
       (the latest table holds only current values), so latest data is readable
       long before step 3 finishes.
    3. Load the versioned table (ingest-previous-version, -enrich, -update,
       -insert), stamp finished_at, and, if metadata_keys is set, load the
       metadata tables. metadata.sql reads the ingest delta from the
       `_enriched` and `_inserted` temp tables, so it must run on every ingest
       and in this transaction. Out-of-order runs also patch the latest table
       here, from `_enriched` (see latest.sql).

    The steps stay in one task, not one task each: the task's
    max_active_tis_per_dag=1 is what stops two runs of the same DAG from
    interleaving registration and ingest.

    If step 3 fails, the latest table is ahead of the versioned table and the run
    stays unfinished. The next ingest of this table starts with step 0, which
    restores those latest rows from the versioned table and deletes the run's
    pipeline_runs row. Step 2 then redoes the change under the new run id.
    sweep_unfinished_pipeline_runs does the same for tables that are not ingested again.

    DDL (initialize.sql + triggers.sql) is handled by the upstream
    versioning_setup_task, which runs in its own transaction before this.
    """
    report_ts_nominal = str(params["report_ts_nominal"])

    def _render(sql_file, extra_params=None):
        return PostgresHookDelphi.render_sql(SQL_DIR / sql_file, params | (extra_params or {}), context)

    logger.info("Running versioning ingest with params", **params)

    # A run that died after registering would trip the ledger check and skew
    # ingest-setup.sql, so clean it up first.
    _run_transaction(pg_hook, [("reconcile_dead_runs", _render("reconcile-dead-runs.sql"))], report_ts_nominal)
    _check_versioning_ledger(pg_hook, params)

    is_latest, current_pipeline_id, next_pipeline_ts = _run_transaction(
        pg_hook, [("ingest_setup", _render("ingest-setup.sql"))], report_ts_nominal, fetch_one=True
    )

    run_params = {
        "is_latest": is_latest,
        "current_pipeline_id": current_pipeline_id,
        "next_pipeline_ts": str(next_pipeline_ts) if next_pipeline_ts is not None else None,
    }

    def _changed(old_alias, new_alias):
        return value_changed_sql(
            old_alias, new_alias, params["value_columns"], params["column_types"], params["value_tolerance"]
        )

    latest_update_time = (
        "latest_update_time",
        _render("update-time.sql", {"update_time_column": "latest_update_time"}),
    )

    # next_pipeline_ts is non-NULL exactly when a later report_ts_nominal is already recorded
    is_in_order = next_pipeline_ts is None
    if is_in_order:
        upsert_params = run_params | {"value_changed_sql": _changed("stored", "EXCLUDED")}
        _run_transaction(
            pg_hook, [("load_latest", _render("latest.sql", upsert_params)), latest_update_time], report_ts_nominal
        )
    else:
        logger.warning(
            f"out-of-order ingest ({report_ts_nominal} < {next_pipeline_ts}): "
            "new keys are not open rows until a later ingest restates them"
        )

    enrich_params = run_params | {"value_changed_sql": _changed("pv", "r")}
    archive_steps = [
        ("define_previous_version", _render("ingest-previous-version.sql", run_params)),
        ("define_enriched_raw_table", _render("ingest-enrich.sql", enrich_params)),
        ("update_existing_rows", _render("ingest-update.sql", run_params)),
        ("insert_new_rows", _render("ingest-insert.sql", run_params)),
        # TODO: Do not run delete - it is slow and its logic is untested. In
        # practice, if we're running sequential backfills, we shouldn't need it
        # anyway.
        # ("delete_invalid_rows", _render("ingest-delete.sql", run_params)),
        ("archive_update_time", _render("update-time.sql", {"update_time_column": "archive_update_time"})),
        # Stamped in the same transaction as the data so readers never see a
        # finished run whose rows are not yet visible.
        (
            "ingest_finish",
            (
                f"UPDATE {params['pipeline_run_schema']}.pipeline_runs "
                f"SET finished_at = clock_timestamp() AT TIME ZONE 'UTC' "
                f"WHERE pipeline_run_id = {int(current_pipeline_id)}"
            ),
        ),
    ]
    if not is_in_order:
        archive_steps += [("patch_latest", _render("latest.sql", {"latest_mode": "patch"})), latest_update_time]
    if params.get("metadata_keys") is not None:
        archive_steps += [
            ("metadata", _render("metadata.sql")),
            ("metadata_update_time", _render("update-time.sql", {"update_time_column": "metadata_update_time"})),
        ]
    _run_transaction(pg_hook, archive_steps, report_ts_nominal)
