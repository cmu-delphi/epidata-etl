"""Task group that handles creating and maintaining a versioning schema."""

import math
import sys

import structlog
from airflow.sdk import Asset, PokeReturnValue, task, task_group
from airflow.task.trigger_rule import TriggerRule
from epiweeks import Week

from dags.common.core.constants import STALE_QUEUE_ENTRY_HOURS
from dags.common.core.queue_ts import queue_ts_from_key
from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.pipeline.task_groups.versioning_ingest import SQL_DIR, run_versioning_ingest
from dags.common.pipeline.utils.datadog_metrics import report_freshness

logger = structlog.get_logger("versioning_task_group")


@task_group
def make_versioning_tasks(
    PG_CONN_ID: str,
    DAG_ID: str,
    schema: dict,
    source_table_name: str,
    report_ts_nominal: str,
    raw_file_name: str,
    versioning_config: dict,
    version_table_name: str = "main",
    # sqrt(double-precision epsilon) is ~1e-08. https://docs.python.org/3/library/sys.html#sys.float_info
    value_tolerance: float = math.sqrt(sys.float_info.epsilon),
    pipeline_run_schema: str = "versioning",
    versioned_asset: Asset | None = None,
):  # pragma: no cover
    """Create versioning tasks for a pipeline.

    This function returns a dictionary with keys "before" and "after". The contents of this dictionary must be added
    to the DAG in order, like:
    ```
    versioning_tasks = make_versioning_tasks(...)
    ...
    first task
    >> next task
    >> versioning_tasks.get("before")
    >> versioning_tasks.get("after")
    ```

    Parameters:
    - PG_CONN_ID: the Airflow connection ID for the Postgres database
    - DAG_ID: the DAG ID, used as the schema name for versioned tables
              (tables land in {DAG_ID}_versioned)
    - schema: dict describing the source table layout. Keys:
        - column_types: {col: type} for all columns (key + value)
        - primary_keys: list of key columns (e.g. geo_value, time_value)
        - value_columns: list of value columns; any diff → row-change
        - metadata_keys: columns for the metadata tables; None to skip
    - source_table_name: the name of the final staging table before versioning
    - report_ts_nominal: the nominal timestamp for the report
    - raw_file_name: the name of the raw data file (e.g. s3 key), used for auditing
    - versioning_config: resolved control-param dict (see GLOBAL_CONST.VERSIONING_CONFIG)
      built by `resolve_config_bundle` in `resolve_pipeline_config`.
    - version_table_name: suffix for the versioned table name and stored procedure,
                  allowing multiple versioned tables per DAG (default: "main")
    - value_tolerance: absolute tolerance for floating point comparisons against
                       the previous version (default: sqrt(machine epsilon))
    - pipeline_run_schema: schema for the shared pipeline_runs metadata table;
                           override in tests to avoid conflicting with local dev
    """

    column_types = schema["column_types"]
    primary_keys = schema["primary_keys"]
    value_columns = schema["value_columns"]
    metadata_keys = schema.get("metadata_keys")
    partition_values = schema.get("partition_values")
    all_columns = list(column_types.keys())

    @task.sensor(poke_interval=10, timeout=24 * 60 * 60, mode="poke")
    def wait_for_queue_ordering(raw_file_name, version_table_name):
        """Pipeline-side dequeue check (consumer).

        Orders by the pull timestamp in raw_file_name (see dags/common/core/queue_ts.py).

        Regular runs do not use this (queue is empty, so they pass through
        immediately); backfill DAGs use this queue by default (unless
        queue_throttle_assets=False).

        The mode=poke is because the poke_interval is fast enough to where
        mode=reschedule's overhead makes a big difference and causes a lot of
        unnecessary work for the scheduler. In practice, the used worker slot is
        not a big deal.

        Polls until no earlier-nominal-timestamp entry for this DAG + source
        exists in run_queue, ensuring FIFO ordering when multiple backfill runs
        are in-flight. The asset-side producer (throttle_asset_event) enqueues
        and waits for capacity; this sensor waits for earlier runs to clear
        before versioning begins, then dequeues on completion.
        """
        pg_hook = PostgresHookDelphi(postgres_conn_id=PG_CONN_ID)
        # pipeline_run_schema is created upstream by the create_schemas task.
        pg_hook.run_locked(
            check_sql=f"""
                SELECT 1 FROM information_schema.tables
                WHERE table_schema = '{pipeline_run_schema}' AND table_name = 'run_queue'
            """,
            ddl_sql=f"""
                SELECT pg_advisory_xact_lock(hashtext('create_table:{pipeline_run_schema}.run_queue'));
                CREATE TABLE IF NOT EXISTS {pipeline_run_schema}.run_queue (
                  dag_id TEXT NOT NULL,
                  source TEXT NOT NULL,
                  queue_key TEXT NOT NULL,
                  report_ts_nominal TIMESTAMP NOT NULL,
                  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                  PRIMARY KEY (dag_id, source, queue_key)
                );
            """,
            name=f"create {pipeline_run_schema}.run_queue",
        )
        blocking = pg_hook.get_first(
            f"""SELECT 1 FROM {pipeline_run_schema}.run_queue
            WHERE dag_id = %s AND source = %s
              AND report_ts_nominal < %s::timestamp
              AND created_at > NOW() - INTERVAL '{STALE_QUEUE_ENTRY_HOURS} hours'
            LIMIT 1""",
            parameters=(DAG_ID, version_table_name, queue_ts_from_key(raw_file_name)),
        )
        return PokeReturnValue(is_done=blocking is None)

    _wait_for_earlier_runs = wait_for_queue_ordering(raw_file_name, version_table_name)

    @task(max_active_tis_per_dag=1)
    def versioning_setup_task(version_table_name, versioning_config, **context):
        pg_hook = PostgresHookDelphi(postgres_conn_id=PG_CONN_ID)
        versioned_schema = f"{DAG_ID}_versioned"
        existing = {
            (row[0], row[1])
            for row in pg_hook.get_records(
                f"""
                SELECT table_schema, table_name FROM information_schema.tables
                WHERE (table_schema = '{pipeline_run_schema}' AND table_name IN ('pipeline_runs', 'update_times'))
                   OR (table_schema = '{versioned_schema}' AND table_name IN (
                       '{version_table_name}', '{version_table_name}_audit', 'latest_{version_table_name}'))
                """
            )
        }
        setup_params = {
            "pipeline_run_schema": pipeline_run_schema,
            "dag_schema": DAG_ID,
            "column_types": column_types,
            "primary_keys": primary_keys,
            "version_table_name": version_table_name,
        }
        versioned_tables = {
            (pipeline_run_schema, "pipeline_runs"),
            (versioned_schema, version_table_name),
            (versioned_schema, f"{version_table_name}_audit"),
        }
        if not versioned_tables <= existing:
            pg_hook.run_template(
                sql=SQL_DIR / "initialize.sql",
                params=setup_params
                | {
                    "partition_values": partition_values or [],
                    "init_versioning_with_indices": versioning_config.get("init_versioning_with_indices", True),
                },
                context=context,
            )

        latest_tables = {(pipeline_run_schema, "update_times"), (versioned_schema, f"latest_{version_table_name}")}
        if not latest_tables <= existing:
            # Fill the new latest table from the open rows in the same
            # transaction, so a versioned table made before the latest table
            # existed is served in full.
            pg_hook.run(
                PostgresHookDelphi.render_sql(SQL_DIR / "initialize-latest.sql", setup_params, context)
                + PostgresHookDelphi.render_sql(
                    SQL_DIR / "latest.sql", setup_params | {"latest_mode": "rebuild"}, context
                )
                + PostgresHookDelphi.render_sql(
                    SQL_DIR / "update-time.sql", setup_params | {"update_time_column": "latest_update_time"}, context
                )
            )
            # Tables made after the last grant are not readable by the API role
            # unless default privileges were set.
            grant_schema_permissions(pg_hook, dag_schema=DAG_ID)

        trigger_exists = pg_hook.get_first(
            f"SELECT 1 FROM pg_trigger WHERE tgname = 'after_insert_{DAG_ID}_{version_table_name}'"
        )
        if not trigger_exists:
            pg_hook.run_template(sql=SQL_DIR / "triggers.sql", params=setup_params, context=context)

    versioning_setup = versioning_setup_task(version_table_name, versioning_config)

    @task(max_active_tis_per_dag=1)
    def versioning_ingest_task(
        source_table_name: str,
        report_ts_nominal: str,
        raw_file_name: str,
        version_table_name: str,
        versioning_config: dict,
        **context,
    ):
        pg_hook = PostgresHookDelphi(postgres_conn_id=PG_CONN_ID)

        # The key's pull stamp, so backfills record when the file was pulled rather
        # than when they ran (docs/REPORT_TIME.md).
        report_ts_actual = queue_ts_from_key(raw_file_name)

        init_versioning_with_indices = versioning_config.get("init_versioning_with_indices", True)

        params = {
            "pipeline_run_schema": pipeline_run_schema,
            "dag_schema": DAG_ID,
            "dag_run_id": context["run_id"],
            "raw_file_name": raw_file_name,
            "source_table_name": source_table_name,
            "version_table_name": version_table_name,
            "report_ts_nominal": report_ts_nominal,
            "report_ts_actual": report_ts_actual,
            "primary_keys": primary_keys,
            "all_columns": all_columns,
            "column_types": column_types,
            "value_columns": value_columns,
            "value_tolerance": value_tolerance,
            "metadata_keys": metadata_keys,
            "partition_values": partition_values or [],
            "init_versioning_with_indices": init_versioning_with_indices,
            **versioning_config,
        }

        run_versioning_ingest(pg_hook, params, context)
        if versioning_config.get("emit_freshness_metric", True):
            report_source_freshness(pg_hook, params, context)

    versioning_ingest = versioning_ingest_task(
        source_table_name,
        report_ts_nominal,
        raw_file_name,
        version_table_name,
        versioning_config,
    )

    @task(max_active_tis_per_dag=1)
    def finalize_versioning_with_indices_task(version_table_name: str, versioning_config: dict):
        """Rebuild PK/FK and indexes after ingest. Typically gated to the final
        backfill event, where PK/FK were dropped for ingest speed."""
        if not versioning_config.get("finalize_versioning_with_indices", True):
            return

        pg_hook = PostgresHookDelphi(postgres_conn_id=PG_CONN_ID)
        build_versioning_indices(
            pg_hook,
            dag_schema=DAG_ID,
            version_table_name=version_table_name,
            primary_keys=list(primary_keys),
            pipeline_run_schema=pipeline_run_schema,
        )
        # Re-grant SELECT — newly built tables/indexes don't inherit role
        # privileges, so a fresh backfill leaves the API role unable to read
        # until permissions are re-applied.
        grant_schema_permissions(pg_hook, dag_schema=DAG_ID)

    _rebuild = finalize_versioning_with_indices_task(version_table_name, versioning_config)

    # NONE_FAILED_MIN_ONE_SUCCESS: dequeue only when at least one upstream
    # actually ran, not when all of them skipped. That keeps the skipped branch
    # in claims (inpatient vs outpatient) from dequeueing the active branch's
    # entry. If the active branch fails, the stale entry timeout cleans up.
    @task(trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS)
    def dequeue_run(raw_file_name, version_table_name):
        from dags.common.asset.utils.helper_functions import remove_from_run_queue

        pg_hook = PostgresHookDelphi(postgres_conn_id=PG_CONN_ID)
        remove_from_run_queue(pg_hook, DAG_ID, version_table_name, raw_file_name, pipeline_run_schema)

    _dequeue = dequeue_run(raw_file_name, version_table_name)

    (_wait_for_earlier_runs >> versioning_setup >> versioning_ingest >> [_dequeue, _rebuild])
    if versioned_asset is not None:

        @task(outlets=[versioned_asset])
        def emit_versioned_asset_task(report_ts_nominal, versioning_config, source, **context):
            if not versioning_config.get("emit_versioned_asset", True):
                from airflow.exceptions import AirflowSkipException

                raise AirflowSkipException("Skipping versioned_asset emit (emit_versioned_asset=False)")
            from airflow.sdk import Metadata

            yield Metadata(
                asset=versioned_asset,
                extra={"report_ts_nominal": str(report_ts_nominal), "source": str(source)},
                alias=versioned_asset,
            )

        _emit = emit_versioned_asset_task(report_ts_nominal, versioning_config, version_table_name)
        versioning_ingest >> _emit

    return {
        "before": versioning_setup,
        "after": versioning_ingest,
    }


def report_source_freshness(pg_hook, params, context):
    """Report lag_days and row_count of this run's source table to Datadog.

    The source table holds only the rows that this run landed, so
    MAX(time_value) is the newest date that the source published. A DATE
    time_value is used as is. An INTEGER time_value (NNDSS) is a YYYYWW MMWR
    epiweek, and the last day of that week is used. Tags are
    pipeline:<dag_schema> and source:<version_table_name>.

    The ingest transaction is committed before this runs. Thus a failure here
    must not fail the task, because an Airflow retry would ingest the same
    report again.
    """
    try:
        latest_time_value, row_count = pg_hook.get_first(
            PostgresHookDelphi.render_sql(
                "SELECT MAX(time_value), COUNT(*) FROM {{ params.dag_schema }}.{{ params.source_table_name }}",
                {key: params[key] for key in ("dag_schema", "source_table_name")},
                context,
            )
        )
        latest_date = (
            Week.fromstring(str(latest_time_value)).enddate()
            if isinstance(latest_time_value, int)
            else latest_time_value
        )
    except Exception:
        logger.exception(
            "failed to read source table freshness",
            dag_schema=params["dag_schema"],
            source_table_name=params["source_table_name"],
        )
        return
    report_freshness(
        params["dag_schema"],
        latest_date,
        row_count,
        extra_tags=[f"source:{params['version_table_name']}"],
    )


def build_versioning_indices(
    pg_hook,
    dag_schema: str,
    version_table_name: str,
    primary_keys: list,
    pipeline_run_schema: str = "versioning",
):
    """Rebuild PK, FKs, and indexes on a versioned table and its audit table.

    Idempotent: skips PK/FK additions when they already exist. Postgres has no
    `ALTER TABLE ... ADD CONSTRAINT IF NOT EXISTS`, so we look the constraints
    up in information_schema first. Indexes use `CREATE INDEX IF NOT EXISTS`.

    Shared between the in-pipeline `finalize_versioning_with_indices_task` (after backfill,
    where PK/FK were dropped for ingest speed) and the `build_versioning_indices`
    utility DAG (manual recovery).

    This isn't just an external .sql file because it's handy to see partial
    progress when rebuilding can take many hours.
    """
    schema = f"{dag_schema}_versioned"
    table = f"{schema}.{version_table_name}"
    audit = f"{schema}.{version_table_name}_audit"
    pk_cols = ", ".join(list(primary_keys) + ["report_ts_nominal_start", "is_deleted"])
    main_fk = f"{version_table_name}_pipeline_runs"
    audit_fk = f"{dag_schema}_audit_pipeline_runs"

    logger.info("Rebuilding constraints and indexes", table=table)

    def _create_index_locked(target_table: str, index_name: str, columns_sql: str):
        pg_hook.run_locked(
            check_sql=f"SELECT 1 FROM pg_indexes WHERE schemaname = '{schema}' AND indexname = '{index_name}'",
            ddl_sql=f"""
                SELECT pg_advisory_xact_lock(hashtext('constraint:{target_table}'));
                CREATE INDEX IF NOT EXISTS {index_name} ON {target_table} ({columns_sql})
            """,
            name=f"index {index_name} on {target_table}",
        )

    pg_hook.run_locked(
        check_sql=f"""
            SELECT 1 FROM information_schema.table_constraints
            WHERE constraint_type = 'PRIMARY KEY'
              AND table_schema = '{schema}' AND table_name = '{version_table_name}'
        """,
        ddl_sql=f"""
            SELECT pg_advisory_xact_lock(hashtext('constraint:{table}'));
            ALTER TABLE {table} ADD PRIMARY KEY ({pk_cols})
        """,
        name=f"primary key on {table}",
    )

    pg_hook.run_locked(
        check_sql=f"""
            SELECT 1 FROM information_schema.table_constraints
            WHERE table_schema = '{schema}' AND table_name = '{version_table_name}'
              AND constraint_name = '{main_fk}'
        """,
        ddl_sql=f"""
            SELECT pg_advisory_xact_lock(hashtext('constraint:{table}'));
            ALTER TABLE {table} ADD CONSTRAINT {main_fk}
            FOREIGN KEY (pipeline_run_id) REFERENCES {pipeline_run_schema}.pipeline_runs(pipeline_run_id)
        """,
        name=f"foreign key {main_fk} on {table}",
    )

    _create_index_locked(table, f"{version_table_name}_pipeline_run_id", "pipeline_run_id")
    _create_index_locked(
        table,
        f"{version_table_name}_prev_version_lookup",
        ", ".join(primary_keys) + ", report_ts_nominal_start DESC",
    )
    _create_index_locked(table, f"{version_table_name}_report_ts_nominal_start", "report_ts_nominal_start")
    _create_index_locked(table, f"{version_table_name}_report_ts_nominal_end", "report_ts_nominal_end")

    pg_hook.run_locked(
        check_sql=f"""
            SELECT 1 FROM information_schema.table_constraints
            WHERE table_schema = '{schema}' AND table_name = '{version_table_name}_audit'
              AND constraint_name = '{audit_fk}'
        """,
        ddl_sql=f"""
            SELECT pg_advisory_xact_lock(hashtext('constraint:{audit}'));
            ALTER TABLE {audit} ADD CONSTRAINT {audit_fk}
            FOREIGN KEY (pipeline_run_id) REFERENCES {pipeline_run_schema}.pipeline_runs(pipeline_run_id)
        """,
        name=f"foreign key {audit_fk} on {audit}",
    )

    # The forensic audit_indexed_keys index is intentionally not built here: it
    # serves only ad-hoc audit-history lookups but is maintained on every ingest
    # write (749 GB / 0 scans across all sources). Build it on demand with
    # build_audit_table_indices. audit_pipeline_run_id backs the pipeline_runs
    # cascade delete, so it stays on the write path.
    _create_index_locked(audit, f"{version_table_name}_audit_pipeline_run_id", "pipeline_run_id")

    logger.info("Constraints and indexes rebuilt", table=table)


def build_audit_table_indices(
    pg_hook,
    dag_schema: str,
    version_table_name: str,
    primary_keys: list,
):
    """Build the on-demand forensic key index on a versioned table's audit table.

    audit_indexed_keys covers (primary_keys..., report_ts_nominal_start,
    report_ts_actual, pipeline_run_id, command) and supports ad-hoc lookups of a
    key's full change history in the audit log. It is deliberately excluded from
    initialize.sql and build_versioning_indices because the audit triggers write
    to it on every ingest INSERT and UPDATE, and it serves no pipeline reads (749
    GB / 0 scans across all sources). Build it here only when the forensic lookups
    are actually needed, and drop it again afterwards to keep the write path lean.

    Inline rather than a .sql file for the same reason as build_versioning_indices:
    partial progress is visible while the (potentially many-hour) build runs.
    """
    schema = f"{dag_schema}_versioned"
    audit = f"{schema}.{version_table_name}_audit"
    index_name = f"{version_table_name}_audit_indexed_keys"
    columns_sql = ", ".join(
        list(primary_keys) + ["report_ts_nominal_start", "report_ts_actual", "pipeline_run_id", "command"]
    )

    logger.info("Building audit forensic index", table=audit)
    pg_hook.run_locked(
        check_sql=f"SELECT 1 FROM pg_indexes WHERE schemaname = '{schema}' AND indexname = '{index_name}'",
        ddl_sql=f"""
            SELECT pg_advisory_xact_lock(hashtext('constraint:{audit}'));
            CREATE INDEX IF NOT EXISTS {index_name} ON {audit} ({columns_sql})
        """,
        name=f"index {index_name} on {audit}",
    )
    logger.info("Audit forensic index built", table=audit)


def drop_versioning_indices(pg_hook, dag_schema: str, version_table_name: str):
    """Drop PK, FKs, and indexes on a versioned table and its audit table.

    Inverse of build_versioning_indices. Useful when running a backfill in
    multiple parts: drop the indices once between segments so subsequent
    segments aren't slowed by index maintenance on insert, then rebuild once
    via build_versioning_indices after the whole backfill completes.

    Takes the same advisory locks as build_versioning_indices, so this can't
    race a concurrent finalize_versioning_with_indices_task rebuilding the
    same indices.
    """
    schema = f"{dag_schema}_versioned"
    table = f"{schema}.{version_table_name}"
    audit = f"{schema}.{version_table_name}_audit"
    main_fk = f"{version_table_name}_pipeline_runs"
    audit_fk = f"{dag_schema}_audit_pipeline_runs"

    logger.info("Dropping constraints and indexes", table=table)

    pg_hook.run(f"""
        SELECT pg_advisory_xact_lock(hashtext('constraint:{table}'));
        ALTER TABLE {table} DROP CONSTRAINT IF EXISTS {version_table_name}_pkey;
        ALTER TABLE {table} DROP CONSTRAINT IF EXISTS {main_fk};
        DROP INDEX IF EXISTS {schema}.{version_table_name}_pipeline_run_id;
        DROP INDEX IF EXISTS {schema}.{version_table_name}_prev_version_lookup;
        DROP INDEX IF EXISTS {schema}.{version_table_name}_report_ts_nominal_start;
        DROP INDEX IF EXISTS {schema}.{version_table_name}_report_ts_nominal_end;
    """)

    pg_hook.run(f"""
        SELECT pg_advisory_xact_lock(hashtext('constraint:{audit}'));
        ALTER TABLE {audit} DROP CONSTRAINT IF EXISTS {audit_fk};
        DROP INDEX IF EXISTS {schema}.{version_table_name}_audit_indexed_keys;
        DROP INDEX IF EXISTS {schema}.{version_table_name}_audit_pipeline_run_id;
    """)

    logger.info("Constraints and indexes dropped", table=table)


SHARED_SCHEMA_BY_KIND = {"versioned": "versioning", "nowcasts": "nowcast_registry"}


def grant_schema_permissions(pg_hook, dag_schema: str, role: str = "cast_api_read", schema_kind: str = "versioned"):
    """Grant SELECT on `{dag_schema}_{schema_kind}` (and its shared schema) to `role`.

    The shared schema is `versioning` for `versioned` and `nowcast_registry`
    for `nowcasts`, per `SHARED_SCHEMA_BY_KIND`.

    Shared between the in-pipeline finalize step (so a fresh backfill is
    immediately readable by the API role) and the `grant_schema_permissions`
    utility DAG (manual recovery / one-off role grants).
    """
    schema = f"{dag_schema}_{schema_kind}"
    shared_schema = SHARED_SCHEMA_BY_KIND[schema_kind]
    # Local dev environments often don't have the API role provisioned; skip
    # rather than failing the finalize step.
    if not pg_hook.get_first("SELECT 1 FROM pg_roles WHERE rolname = %s", parameters=(role,)):
        logger.warning("Role does not exist, skipping grant", schema=schema, role=role)
        return

    pg_hook.run_locked(
        check_sql=f"""
            SELECT 1
            WHERE has_schema_privilege('{role}', '{schema}', 'USAGE')
              AND NOT EXISTS (
                  SELECT 1 FROM information_schema.tables
                  WHERE table_schema = '{schema}'
                    AND table_type = 'BASE TABLE'
                    AND NOT has_table_privilege('{role}', table_schema || '.' || table_name, 'SELECT')
              )
        """,
        ddl_sql=f"""
            SELECT pg_advisory_xact_lock(hashtext('grant_schema:{schema}'));
            GRANT USAGE ON SCHEMA {schema} TO {role};
            GRANT SELECT ON ALL TABLES IN SCHEMA {schema} TO {role};
            ALTER DEFAULT PRIVILEGES IN SCHEMA {schema} GRANT SELECT ON TABLES TO {role};
        """,
        name=f"grant SELECT on {schema} to {role}",
    )

    # The shared schema is shared across all pipelines. Multiple pipelines
    # finalizing concurrently all attempt this grant simultaneously, which causes
    # deadlocks on pg_class as each holds row locks in a different order.
    # check_sql skips the grant when already applied; the advisory lock in
    # ddl_sql serialises the rare case where two pipelines both see it as needed.
    pg_hook.run_locked(
        check_sql=f"SELECT 1 WHERE has_schema_privilege('{role}', '{shared_schema}', 'USAGE')",
        ddl_sql=f"""
            SELECT pg_advisory_xact_lock(hashtext('grant_schema:{shared_schema}'));
            GRANT USAGE ON SCHEMA {shared_schema} TO {role};
            GRANT SELECT ON ALL TABLES IN SCHEMA {shared_schema} TO {role};
            ALTER DEFAULT PRIVILEGES IN SCHEMA {shared_schema} GRANT SELECT ON TABLES TO {role};
        """,
        name=f"grant SELECT on {shared_schema} to {role}",
    )
