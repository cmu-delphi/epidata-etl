"""Utility DAGs for versioning table maintenance.

- drop_temp_tables: drop temp tables from a pipeline schema, optionally filtering by date string in table name.
- drop_versioning_tables: drop and recreate a pipeline's versioned schema (or a single versioned table), clearing the matching versioning.pipeline_runs entries.
- cleanup_pipeline_runs: delete orphaned pipeline_runs (no referencing row in any versioned table).
- sweep_unfinished_pipeline_runs: delete pipeline_runs whose ingest never committed (finished_at NULL and started more than max_age_hours ago).
- refresh_metadata_tables: rebuild a pipeline table's metadata tables from a full scan. Ingests keep them current incrementally; run this after a pipeline_runs rollback.
- clip_versioned_table: roll a versioned table back to its state before a cutoff report date, so a backfill can replay from there. See docs/CLIP_VERSIONS.md.
- grant_schema_permissions: grant SELECT on a pipeline's versioned schema + versioning (or nowcasts schema + nowcast_registry) to a role.
- clear_run_queue: delete a DAG's rows from versioning.run_queue, optionally filtering by source and limiting to the earliest N.
- build_versioning_indices: build primary key and foreign key constraints, and create necessary indexes on versioned tables and their audit tables.
- drop_versioning_indices: drop the PK/FK constraints and indexes built by build_versioning_indices. Useful if scheduling a large backfill on an existing versioning table.
- build_audit_table_indices: build the on-demand forensic key index on an audit table. Not maintained on the ingest write path, so build it only when audit-history lookups are needed.
- drop_nowcasts: delete one nowcast artifact's predictions and registry rows for a source over a date range, so that the nowcast backfill reruns those dates.

Manual trigger only — schedule=None.
"""

import importlib
from datetime import datetime
from pathlib import Path

from airflow.sdk import Param, dag, task

import dags.common.core.constants as GLOBAL_CONST
from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.pipeline.task_groups.versioning import (
    SHARED_SCHEMA_BY_KIND,
    build_audit_table_indices,
    build_versioning_indices,
    drop_versioning_indices,
    grant_schema_permissions,
)

VERSIONING_SQL_DIR = Path(GLOBAL_CONST.BASE_SQL_PATH) / "common" / "versioning"


def _discover_versioned_pipeline_ids() -> list[str]:
    """Return PIPELINE_IDs for every delphi_* package that uses make_versioning_tasks."""
    dags_dir = Path(__file__).parent
    ids = []
    for pipeline_dir in sorted(dags_dir.glob("delphi_*")):
        if not pipeline_dir.is_dir():
            continue
        if not (pipeline_dir / "utils" / "constants.py").exists():
            continue
        if not any("make_versioning_tasks" in f.read_text() for f in pipeline_dir.rglob("*.py")):
            continue
        mod = importlib.import_module(f"dags.{pipeline_dir.name}.utils.constants")
        if hasattr(mod, "PIPELINE_ID"):
            ids.append(mod.PIPELINE_ID)
    return ids


PIPELINE_IDS = _discover_versioned_pipeline_ids()

VERSION_TABLE_NAMES = ["main", "aux_data", "inpatient_adm", "outpatient_ov", "cases", "vaccinations"]


@dag(
    dag_id="drop_temp_tables",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=[GLOBAL_CONST.TAG_UTILS],
    params={
        "pipeline_id": Param(
            None,
            type=["string", "null"],
            enum=[None, *PIPELINE_IDS],
            minLength=1,
            description="Which pipeline schema to clear temp tables from.",
        ),
        "date_filter": Param(
            "",
            description="Optional YYYYMMDD string to restrict drops to tables whose name contains that date. Leave empty to drop all temp tables in the schema.",
        ),
    },
)
def drop_temp_tables():
    @task
    def clear(**context):
        params = context["params"]
        pipeline_id = params["pipeline_id"]
        date_filter = params["date_filter"].strip()
        pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)

        if date_filter:
            tables = pg_hook.get_records(
                "SELECT tablename FROM pg_tables WHERE schemaname = %s AND tablename LIKE %s",
                parameters=(pipeline_id, f"%{date_filter}%"),
            )
        else:
            tables = pg_hook.get_records(
                "SELECT tablename FROM pg_tables WHERE schemaname = %s",
                parameters=(pipeline_id,),
            )

        print(
            f"Dropping {len(tables)} temp tables from schema '{pipeline_id}'"
            + (f" matching '{date_filter}'" if date_filter else "")
            + "."
        )
        for (table_name,) in tables:
            pg_hook.run_locked(
                check_sql=f"SELECT 1 WHERE to_regclass('{pipeline_id}.{table_name}') IS NULL",
                ddl_sql=f"""
                    SELECT pg_advisory_xact_lock(hashtext('drop_table:{pipeline_id}.{table_name}'));
                    DROP TABLE IF EXISTS {pipeline_id}.{table_name} CASCADE
                """,
                name=f"drop {pipeline_id}.{table_name}",
            )
        print("Done.")

    clear()


drop_temp_tables()


@dag(
    dag_id="drop_versioning_tables",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=[GLOBAL_CONST.TAG_UTILS],
    params={
        "pipeline_id": Param(
            None,
            type=["string", "null"],
            enum=[None, *PIPELINE_IDS],
            description="Which pipeline's versioned schema + pipeline_runs entries to drop.",
        ),
        "version_table_name": Param(
            None,
            type=["string", "null"],
            enum=[None, *VERSION_TABLE_NAMES],
            description=(
                "Leave null to drop the entire <pipeline_id>_versioned schema plus every "
                "pipeline_runs entry for the pipeline. Set this to instead target just that one "
                "versioned table (and only its pipeline_runs entries) — use this for pipelines "
                "with more than one versioned table, e.g. claims_data's inpatient_adm and outpatient_ov."
            ),
        ),
        "i_understand_this_is_destructive": Param(
            False,
            type="boolean",
            title="I have double checked that this is what I want to do, I understand that this is a very destructive action",
            description="Red button cover: must be checked to proceed. Running this DROPs the entire versioned schema for the selected pipeline — all versioned data is irrecoverably destroyed.",
        ),
    },
)
def drop_versioning_tables():
    @task
    def drop(**context):
        pipeline_id = context["params"]["pipeline_id"]
        version_table_name = context["params"]["version_table_name"]
        if not pipeline_id:
            raise ValueError("pipeline_id is required — select a pipeline before running.")
        if not context["params"]["i_understand_this_is_destructive"]:
            raise ValueError("Refusing to run: check 'I have double checked ...' to confirm this destructive action.")
        pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
        schema = f"{pipeline_id}_versioned"

        # DDL must run before the pipeline_runs delete: the versioned table FKs to
        # pipeline_runs, so deleting the parent rows first can violate it.
        if version_table_name:
            table = f"{schema}.{version_table_name}"
            audit_table = f"{schema}.{version_table_name}_audit"
            metadata_tables = ", ".join(
                f"{schema}.metadata_{version_table_name}_{suffix}"
                for suffix in ("time_value", "all_versions", "other_keys", "coverage_crossref")
            )
            latest_table = f"{schema}.latest_{version_table_name}"
            print(f"Dropping table {table}, {audit_table}, {latest_table}, and its metadata tables")
            pg_hook.run_locked(
                check_sql="SELECT 1 WHERE FALSE",
                ddl_sql=f"""
                    SELECT pg_advisory_xact_lock(hashtext('drop_table:{table}'));
                    DROP TABLE IF EXISTS {table} CASCADE;
                    DROP TABLE IF EXISTS {audit_table} CASCADE;
                    DROP TABLE IF EXISTS {latest_table};
                    DROP TABLE IF EXISTS {metadata_tables};
                """,
                name=f"drop {table} and {audit_table}",
            )
            delete_sql = "DELETE FROM versioning.pipeline_runs WHERE dag_name = %s AND version_table_name = %s"
            update_times_sql = "DELETE FROM versioning.update_times WHERE dag_name = %s AND version_table_name = %s"
            # run_queue calls the versioned table name `source`.
            run_queue_sql = "DELETE FROM versioning.run_queue WHERE dag_id = %s AND source = %s"
            delete_params = (pipeline_id, version_table_name)
            count_sql = "SELECT COUNT(*) FROM versioning.pipeline_runs WHERE dag_name = %s AND version_table_name = %s"
        else:
            print(f"Recreating schema {schema}")
            # check_sql=None-equivalent: recreating a schema is never "already
            # applied", so gate on the advisory lock alone via an always-empty check.
            pg_hook.run_locked(
                check_sql="SELECT 1 WHERE FALSE",
                ddl_sql=f"""
                    SELECT pg_advisory_xact_lock(hashtext('create_schema:{schema}'));
                    DROP SCHEMA IF EXISTS {schema} CASCADE;
                    CREATE SCHEMA {schema};
                """,
                name=f"recreate schema {schema}",
            )
            delete_sql = "DELETE FROM versioning.pipeline_runs WHERE dag_name = %s"
            update_times_sql = "DELETE FROM versioning.update_times WHERE dag_name = %s"
            run_queue_sql = "DELETE FROM versioning.run_queue WHERE dag_id = %s"
            delete_params = (pipeline_id,)
            count_sql = "SELECT COUNT(*) FROM versioning.pipeline_runs WHERE dag_name = %s"

        # Leaving these behind makes ingest-setup.sql's next_pipeline CTE return a non-NULL
        # t2p forever, so every later row is inserted closed and the previous-version fast
        # path (which matches only open rows) stops matching for good.
        count = pg_hook.get_first(count_sql, parameters=delete_params)
        rows_to_delete = count[0] if count else 0
        pg_hook.run(delete_sql, parameters=delete_params)
        # Stale queue entries would hold up the next ingest until they time out.
        # Both tables are created lazily, so they may not exist.
        for table_name, cleanup_sql in (("update_times", update_times_sql), ("run_queue", run_queue_sql)):
            if pg_hook.get_first("SELECT to_regclass(%s)", parameters=(f"versioning.{table_name}",))[0] is not None:
                pg_hook.run(cleanup_sql, parameters=delete_params)
        target = f"dag_name = '{pipeline_id}'"
        if version_table_name:
            target += f", version_table_name = '{version_table_name}'"
        print(f"Deleted {rows_to_delete} pipeline_runs rows for {target}.")
        print("Done.")

    drop()


drop_versioning_tables()


def _versioned_tables_referencing_pipeline_runs(pg_hook):
    """Top-level *_versioned tables that carry a pipeline_run_id column.

    Enumerate by column presence rather than FK constraint: FKs are routinely
    dropped for ingest speed, so a constraint-based search would miss tables
    whose rows are still live. Select only top-level tables — a partitioned
    parent (relkind 'p') covers all its partitions, so partition children (rows
    in pg_inherits) are excluded.
    """
    return pg_hook.get_records(
        """
        SELECT n.nspname, c.relname
        FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        JOIN pg_attribute a ON a.attrelid = c.oid AND a.attname = 'pipeline_run_id' AND NOT a.attisdropped
        WHERE n.nspname ~ '_versioned$'
          AND c.relkind IN ('r', 'p')
          AND c.relname !~ '^latest_'
          AND NOT EXISTS (SELECT 1 FROM pg_inherits i WHERE i.inhrelid = c.oid)
        """,
    )


def _ensure_pipeline_runs_index(pg_hook, tables):
    """Index pipeline_run_id on each given table so the orphan anti-joins (and
    any FK checks) hit an index instead of seq-scanning every versioned table.
    Indexing a partitioned parent propagates to all its partitions.
    """
    for schema, table in tables:
        idx = f"{table}_pipeline_run_id"
        print(f"Ensuring index {idx} on {schema}.{table}")
        pg_hook.run_locked(
            check_sql=f"SELECT 1 FROM pg_indexes WHERE schemaname = '{schema}' AND indexname = '{idx}'",
            ddl_sql=f"""
                SELECT pg_advisory_xact_lock(hashtext('constraint:{schema}.{table}'));
                CREATE INDEX IF NOT EXISTS {idx} ON {schema}.{table} (pipeline_run_id)
            """,
            name=f"index {idx} on {schema}.{table}",
        )


@dag(
    dag_id="cleanup_pipeline_runs",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=[GLOBAL_CONST.TAG_UTILS],
)
def cleanup_pipeline_runs():
    @task
    def cleanup():
        pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
        tables = _versioned_tables_referencing_pipeline_runs(pg_hook)
        if not tables:
            # No referencing tables would make every run look orphaned; refuse to
            # wipe pipeline_runs on what is almost certainly a query/schema fluke.
            print("No versioned tables with pipeline_run_id found; skipping to avoid deleting all pipeline_runs.")
            return
        _ensure_pipeline_runs_index(pg_hook, tables)
        # A run is orphaned when it finished and no versioned table references its pipeline_run_id.
        # Unfinished runs can still have rows in the latest table, which the helper does not count.
        # reconcile-dead-runs.sql finds them through these rows, so leave them to the next ingest
        # or to sweep_unfinished_pipeline_runs.
        clauses = " AND ".join(
            f"NOT EXISTS (SELECT 1 FROM {schema}.{table} ref WHERE ref.pipeline_run_id = pr.pipeline_run_id)"
            for schema, table in tables
        )
        print(f"Deleting orphaned pipeline_runs (no referencing row across {len(tables)} versioned tables)")
        pg_hook.run(f"DELETE FROM versioning.pipeline_runs pr WHERE pr.finished_at IS NOT NULL AND {clauses}")
        print("Done.")

    cleanup()


cleanup_pipeline_runs()


@dag(
    dag_id="sweep_unfinished_pipeline_runs",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=[GLOBAL_CONST.TAG_UTILS],
    params={
        "max_age_hours": Param(
            24,
            type="number",
            minimum=1,
            description="Only sweep runs that started more than this many hours ago. No ingest should take this long.",
        ),
        "dry_run": Param(False, type="boolean", description="Report what would be deleted without deleting."),
    },
)
def sweep_unfinished_pipeline_runs():
    """Remove pipeline_runs left behind by ingests that never committed.

    run_versioning_ingest registers the run in one transaction and stamps
    finished_at in the transaction that commits the data, so a run that is
    old and still has finished_at NULL died in between. Deleting such a run also
    restores the latest-table rows that it wrote (reconcile-dead-runs.sql). The
    next ingest of a table does the same, so this DAG is for tables that are not
    ingested again. Rows that do have referencing versioned rows are reported but
    never deleted, since backfill tables run without the FK that would otherwise
    block the delete.
    """

    @task
    def sweep(**context):
        params = context["params"]
        pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
        tables = _versioned_tables_referencing_pipeline_runs(pg_hook)
        if not tables:
            print("No versioned tables with pipeline_run_id found; skipping.")
            return
        _ensure_pipeline_runs_index(pg_hook, tables)
        stale = "pr.finished_at IS NULL AND pr.started_at < (now() AT TIME ZONE 'UTC') - make_interval(hours => %s)"
        unreferenced = " AND ".join(
            f"NOT EXISTS (SELECT 1 FROM {schema}.{table} ref WHERE ref.pipeline_run_id = pr.pipeline_run_id)"
            for schema, table in tables
        )
        cols = "pr.pipeline_run_id, pr.dag_name, pr.version_table_name, pr.dag_run_id, pr.started_at"
        age = params["max_age_hours"]

        referenced = pg_hook.get_records(
            f"SELECT {cols} FROM versioning.pipeline_runs pr WHERE {stale} AND NOT ({unreferenced}) ORDER BY 1",
            parameters=(age,),
        )
        for row in referenced:
            print(f"WARNING: unfinished run has versioned rows, leaving it alone: {row}")

        victims = pg_hook.get_records(
            f"SELECT {cols} FROM versioning.pipeline_runs pr WHERE {stale} AND {unreferenced} ORDER BY 1",
            parameters=(age,),
        )
        for row in victims:
            print(f"{'Would delete' if params['dry_run'] else 'Deleting'}: {row}")
        if params["dry_run"] or not victims:
            print(f"{len(victims)} unfinished run(s) older than {age}h; dry_run={params['dry_run']}.")
            return
        # reconcile-dead-runs.sql also restores the latest rows that these runs wrote.
        runs_by_table = {}
        for run_id, dag_name, version_table_name, *_ in victims:
            runs_by_table.setdefault((dag_name, version_table_name), []).append(run_id)
        for (dag_name, version_table_name), run_ids in runs_by_table.items():
            sql = PostgresHookDelphi.render_sql(
                VERSIONING_SQL_DIR / "reconcile-dead-runs.sql",
                {"dag_schema": dag_name, "version_table_name": version_table_name, "run_ids": run_ids},
                context,
            )
            pg_hook.run(sql)
        print(f"Deleted {len(victims)} unfinished run(s) older than {age}h.")

    sweep()


sweep_unfinished_pipeline_runs()


@dag(
    dag_id="refresh_metadata_tables",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=[GLOBAL_CONST.TAG_UTILS],
    params={
        "dag_schema": Param(
            None,
            type=["string", "null"],
            enum=[None, *PIPELINE_IDS],
            description="The pipeline schema prefix (e.g. 'nhsn' → nhsn_versioned).",
        ),
        "version_table_name": Param(
            "main",
            type="string",
            description=f"Name of the versioned table (typically 'main'). Common values: {VERSION_TABLE_NAMES}.",
        ),
        "primary_keys": Param(
            ["signal", "geo_type", "geo_value", "fill_method", "time_value"],
            type="array",
            description="Primary key columns for the versioned table. Used to determine if signal-scoped indexes are needed.",
        ),
        "metadata_keys": Param(
            ["signal", "fill_method", "geo_type", "geo_value"],
            type="array",
            description="Columns projected into the other_keys metadata materialized view.",
        ),
    },
)
def refresh_metadata_tables():
    @task
    def refresh(**context):
        _rebuild_metadata_tables(PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID), context)
        print("Done.")

    refresh()


refresh_metadata_tables()


def _rebuild_metadata_tables(pg_hook, context):
    params = context["params"]
    sql = PostgresHookDelphi.render_sql(
        VERSIONING_SQL_DIR / "metadata.sql", params | {"metadata_rebuild": True}, context
    ) + PostgresHookDelphi.render_sql(
        VERSIONING_SQL_DIR / "update-time.sql", params | {"update_time_column": "metadata_update_time"}, context
    )
    print(f"Rebuilding metadata tables for {params['dag_schema']}_versioned.{params['version_table_name']}")
    pg_hook.run(sql)


@dag(
    dag_id="clip_versioned_table",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=[GLOBAL_CONST.TAG_UTILS],
    params={
        "dag_schema": Param(
            None,
            type=["string", "null"],
            enum=[None, *PIPELINE_IDS],
            description="The pipeline schema prefix (e.g. 'nhsn' → nhsn_versioned).",
        ),
        "version_table_name": Param(
            "main",
            type="string",
            description=f"Name of the versioned table (typically 'main'). Common values: {VERSION_TABLE_NAMES}.",
        ),
        "primary_keys": Param(
            ["signal", "geo_type", "geo_value", "fill_method", "time_value"],
            type="array",
            description="Primary key columns for the versioned table.",
        ),
        "metadata_keys": Param(
            ["signal", "fill_method", "geo_type", "geo_value"],
            type="array",
            description="Columns projected into the other_keys metadata table, for the rebuild after the clip.",
        ),
        "cutoff": Param(
            None,
            type=["string", "null"],
            format="date",
            description="Every run with report_ts_nominal on or after this date (YYYY-MM-DD) is removed. "
            "Rerun the pipeline's backfill with start_date set to this date afterwards.",
        ),
        "dry_run": Param(
            True,
            type="boolean",
            description="Check the guards and log what would change, without changing anything.",
        ),
        "i_understand_this_is_destructive": Param(
            False,
            type="boolean",
            title="I have paused the pipeline and its backfill, and I understand this deletes versioned data",
            description="Red button cover: must be checked when dry_run is off.",
        ),
    },
)
def clip_versioned_table():
    """Remove every run at or after a cutoff from one versioned table.

    Pause the pipeline DAG and its backfill DAG first. The preflight refuses to
    run while the pipeline has queued or unfinished ingests, but it cannot stop a
    run that starts after the check. See docs/CLIP_VERSIONS.md.
    """

    @task
    def clip(**context):
        params = context["params"]
        pipeline_id = params["dag_schema"]
        table = params["version_table_name"]
        if not pipeline_id or not params["cutoff"]:
            raise ValueError("dag_schema and cutoff are required.")
        if not params["dry_run"] and not params["i_understand_this_is_destructive"]:
            raise ValueError("Refusing to run: check the confirmation box, or turn dry_run on.")
        pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID, enable_log_db_messages=True)

        unfinished = pg_hook.get_first(
            """SELECT count(*) FROM versioning.pipeline_runs
            WHERE dag_name = %s AND version_table_name = %s AND finished_at IS NULL
              AND started_at > (now() AT TIME ZONE 'UTC') - make_interval(hours => %s)""",
            parameters=(pipeline_id, table, GLOBAL_CONST.STALE_QUEUE_ENTRY_HOURS),
        )[0]
        queued = 0
        if pg_hook.get_first("SELECT to_regclass('versioning.run_queue')")[0]:
            queued = pg_hook.get_first(
                """SELECT count(*) FROM versioning.run_queue
                WHERE dag_id = %s AND created_at > NOW() - make_interval(hours => %s)""",
                parameters=(pipeline_id, GLOBAL_CONST.STALE_QUEUE_ENTRY_HOURS),
            )[0]
        if unfinished or queued:
            raise ValueError(
                f"{pipeline_id}: {unfinished} unfinished ingest(s) and {queued} run_queue entries. "
                "Pause the pipeline and its backfill and let them drain (or clear_run_queue) first."
            )

        print(f"Clipping {pipeline_id}_versioned.{table} from {params['cutoff']} (dry_run={params['dry_run']})")
        pg_hook.run(PostgresHookDelphi.render_sql(VERSIONING_SQL_DIR / "clip.sql", params, context))

    @task
    def finish(**context):
        params = context["params"]
        if params["dry_run"]:
            print("Dry run; nothing to vacuum or rebuild.")
            return
        pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
        table = f"{params['dag_schema']}_versioned.{params['version_table_name']}"
        latest = f"{params['dag_schema']}_versioned.latest_{params['version_table_name']}"
        tables = [table, f"{table}_audit"]
        if pg_hook.get_first("SELECT to_regclass(%s)", parameters=(latest,))[0] is not None:
            tables.append(latest)
        for t in tables:
            print(f"VACUUM (ANALYZE) {t}")
            pg_hook.run(f"VACUUM (ANALYZE) {t}", autocommit=True)
        _rebuild_metadata_tables(pg_hook, context)
        print(f"Done. Now rerun the {params['dag_schema']} backfill with start_date={params['cutoff']}.")

    clip() >> finish()


clip_versioned_table()


@dag(
    dag_id="grant_schema_permissions",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=[GLOBAL_CONST.TAG_UTILS],
    params={
        "pipeline_id": Param(
            None,
            type=["string", "null"],
            enum=[None, *PIPELINE_IDS],
            description="Which pipeline's schema to grant permissions on.",
        ),
        "schema_kind": Param(
            "versioned",
            type="string",
            enum=list(SHARED_SCHEMA_BY_KIND),
            description=(
                "Target `{pipeline_id}_versioned` (+ versioning) or `{pipeline_id}_nowcasts` (+ nowcast_registry)."
            ),
        ),
        "role": Param(
            "cast_api_read",
            type="string",
            description="The Postgres role to receive SELECT privileges.",
        ),
    },
)
def _grant_schema_permissions():
    @task
    def grant(**context):
        params = context["params"]
        pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
        grant_schema_permissions(
            pg_hook,
            dag_schema=params["pipeline_id"],
            role=params["role"],
            schema_kind=params["schema_kind"],
        )
        print("Done.")

    grant()


_grant_schema_permissions()


@dag(
    dag_id="clear_run_queue",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=[GLOBAL_CONST.TAG_UTILS],
    params={
        "dag_id": Param(
            type="string",
            enum=PIPELINE_IDS,
            description="Delete rows for this dag_id.",
        ),
        "version_table_name": Param(
            None,
            type=["string", "null"],
            enum=[None, *VERSION_TABLE_NAMES],
            description=(
                "If set, only delete rows for this source (the run_queue `source` column, which matches the "
                "pipeline's version_table_name, e.g. claims_data's inpatient_adm)."
            ),
        ),
        "earliest_n": Param(
            None,
            type=["integer", "null"],
            minimum=1,
            description=(
                "If set, delete only the N matching rows with the earliest pull timestamp (report_ts_nominal). "
                "Use 1 to unblock a queue whose head run is stuck. Leave null to delete every matching row."
            ),
        ),
        "dry_run": Param(False, type="boolean", description="List the rows that would be deleted without deleting."),
    },
)
def clear_run_queue():
    @task
    def clear(**context):
        params = context["params"]
        pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
        filters = {"dag_id": params["dag_id"], "source": params["version_table_name"]}
        filters = {col: val for col, val in filters.items() if val}
        where = " AND ".join(f"{col} = %s" for col in filters)
        limit = "LIMIT %s" if params["earliest_n"] else ""
        args = (*filters.values(), *([params["earliest_n"]] if params["earliest_n"] else []))
        rows = pg_hook.get_records(
            f"SELECT dag_id, source, queue_key, report_ts_nominal FROM versioning.run_queue "
            f"WHERE {where} ORDER BY report_ts_nominal {limit}",
            parameters=args,
        )
        for row in rows:
            print(f"{'Would delete' if params['dry_run'] else 'Deleting'}: {row}")
        if params["dry_run"] or not rows:
            print(f"{len(rows)} matching row(s); dry_run={params['dry_run']}.")
            return
        # Delete by the listed primary keys so only the printed rows go.
        # psycopg3 binds parameters on the server, so a Python tuple cannot expand into an IN list.
        pg_hook.run(
            "DELETE FROM versioning.run_queue WHERE (dag_id, source, queue_key) IN "
            "(SELECT * FROM unnest(%s::text[], %s::text[], %s::text[]))",
            parameters=[list(column) for column in zip(*(row[:3] for row in rows))],
        )
        print(f"Deleted {len(rows)} row(s) from versioning.run_queue.")

    clear()


clear_run_queue()


@dag(
    dag_id="build_versioning_indices",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=[GLOBAL_CONST.TAG_UTILS],
    params={
        "dag_schema": Param(
            None,
            type=["string", "null"],
            enum=[None, *PIPELINE_IDS],
            description="The pipeline schema prefix (e.g. 'nhsn' → nhsn_versioned).",
        ),
        "version_table_name": Param(
            "main",
            type="string",
            description=f"Name of the versioned table (typically 'main'). Common values: {VERSION_TABLE_NAMES}.",
        ),
        "primary_keys": Param(
            ["signal", "geo_type", "geo_value", "fill_method", "time_value"],
            type="array",
            description="Primary key columns for the versioned table.",
        ),
        "pipeline_run_schema": Param(
            "versioning",
            type="string",
            description="Schema containing the pipeline_runs table (almost always 'versioning').",
        ),
    },
)
def _build_versioning_indices():
    @task
    def rebuild(**context):
        params = context["params"]
        pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
        build_versioning_indices(
            pg_hook,
            dag_schema=params["dag_schema"],
            version_table_name=params["version_table_name"],
            primary_keys=params["primary_keys"],
            pipeline_run_schema=params["pipeline_run_schema"],
        )
        print("Done.")

    rebuild()


_build_versioning_indices()


@dag(
    dag_id="build_audit_table_indices",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=[GLOBAL_CONST.TAG_UTILS],
    params={
        "dag_schema": Param(
            None,
            type=["string", "null"],
            enum=[None, *PIPELINE_IDS],
            description="The pipeline schema prefix (e.g. 'nhsn' → nhsn_versioned).",
        ),
        "version_table_name": Param(
            "main",
            type="string",
            description=f"Name of the versioned table (typically 'main'). Common values: {VERSION_TABLE_NAMES}.",
        ),
        "primary_keys": Param(
            ["signal", "geo_type", "geo_value", "fill_method", "time_value"],
            type="array",
            description="Primary key columns for the versioned table.",
        ),
    },
)
def _build_audit_table_indices():
    @task
    def build(**context):
        params = context["params"]
        pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
        build_audit_table_indices(
            pg_hook,
            dag_schema=params["dag_schema"],
            version_table_name=params["version_table_name"],
            primary_keys=params["primary_keys"],
        )
        print("Done.")

    build()


_build_audit_table_indices()


@dag(
    dag_id="drop_versioning_indices",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=[GLOBAL_CONST.TAG_UTILS],
    params={
        "dag_schema": Param(
            None,
            type=["string", "null"],
            enum=[None, *PIPELINE_IDS],
            description="The pipeline schema prefix (e.g. 'nhsn' → nhsn_versioned).",
        ),
        "version_table_name": Param(
            "main",
            type="string",
            description=f"Name of the versioned table (typically 'main'). Common values: {VERSION_TABLE_NAMES}.",
        ),
    },
)
def _drop_versioning_indices():
    @task
    def drop(**context):
        params = context["params"]
        pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
        drop_versioning_indices(
            pg_hook,
            dag_schema=params["dag_schema"],
            version_table_name=params["version_table_name"],
        )
        print("Done.")

    drop()


_drop_versioning_indices()


@dag(
    dag_id="drop_nowcasts",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=[GLOBAL_CONST.TAG_UTILS],
    params={
        "source": Param(
            type="string",
            minLength=1,
            description="Registry source label (e.g. 'nhsn', 'inpatient_adm', 'outpatient_ov').",
        ),
        "artifact_id": Param(type="string", pattern="^[0-9a-f]{16}$"),
        "start_date": Param(type="string", format="date"),
        "end_date": Param(type="string", format="date", description="Inclusive. Set equal to start_date for one date."),
        "dry_run": Param(True, type="boolean", description="Only log the number of rows that match."),
    },
)
def _drop_nowcasts():
    @task
    def drop(**context) -> dict[str, int]:
        from dags.common.pipeline.nowcast.registry import drop_nowcasts

        params = context["params"]
        return drop_nowcasts(
            PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID),
            source=params["source"],
            artifact_id=params["artifact_id"],
            start_date=params["start_date"],
            end_date=params["end_date"],
            dry_run=params["dry_run"],
        )

    drop()


_drop_nowcasts()
