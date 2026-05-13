"""Utility DAGs for versioning table maintenance.

- drop_temp_tables: drop temp tables from a pipeline schema, optionally filtering by date string in table name.
- drop_versioning_tables: nuke a pipeline's versioned schema + pipeline_runs history.
- refresh_metadata_tables: recompute materialized metadata views for a pipeline table.
- grant_schema_permissions: grant SELECT on a pipeline's versioned schema + versioning to a role.
- clear_run_queue: delete rows from versioning.run_queue, optionally filtering by dag_id and/or queue_key, or drop the table entirely.
- finalize_versioning_with_indices: build primary key and foreign key constraints, and create necessary indexes on versioned tables and their audit tables.

Manual trigger only — schedule=None.
"""

from datetime import datetime
from pathlib import Path

from airflow.sdk import Param, dag, task

import dags.common.core.constants as GLOBAL_CONST
from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.pipeline.task_groups.versioning import build_versioning_indices

PIPELINE_IDS = [
    "claims_data",
    "nhsn",
    "nndss",
    "nssp",
    "nwss",
    "pophive",
    "nrevss",
    "sleepcycle",
    "va_respiratory",
]


@dag(
    dag_id="drop_temp_tables",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=[GLOBAL_CONST.TAG_UTILS],
    params={
        "pipeline_id": Param(
            PIPELINE_IDS[0],
            type="string",
            enum=PIPELINE_IDS,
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
            pg_hook.run(f"DROP TABLE IF EXISTS {pipeline_id}.{table_name} CASCADE")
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
            PIPELINE_IDS[0],
            type="string",
            enum=PIPELINE_IDS,
            description="Which pipeline's versioned schema + pipeline_runs entries to drop.",
        )
    },
)
def drop_versioning_tables():
    @task
    def drop(**context):
        pipeline_id = context["params"]["pipeline_id"]
        pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
        schema = f"{pipeline_id}_versioned"
        print(f"Dropping schema {schema} and pipeline_runs entries for {pipeline_id}")

        # Index pipeline_run_id on all tables in all *_versioned schemas before
        # deleting from pipeline_runs — every versioned schema has a FK to
        # pipeline_runs, so Postgres checks all of them on each deleted row.
        all_versioned_tables = pg_hook.get_records(
            "SELECT schemaname, tablename FROM pg_tables WHERE schemaname LIKE '%%_versioned'",
        )
        for tbl_schema, table in all_versioned_tables:
            idx = f"{table}_pipeline_run_id"
            print(f"Ensuring index {idx} on {tbl_schema}.{table}")
            pg_hook.run(f"CREATE INDEX IF NOT EXISTS {idx} ON {tbl_schema}.{table} (pipeline_run_id)")

        pg_hook.run(
            "DELETE FROM versioning.pipeline_runs WHERE dag_name = %s",
            parameters=(pipeline_id,),
        )
        pg_hook.run(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        print("Done.")

    drop()


drop_versioning_tables()


@dag(
    dag_id="refresh_metadata_tables",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=[GLOBAL_CONST.TAG_UTILS],
    params={
        "dag_schema": Param(
            PIPELINE_IDS[0],
            type="string",
            enum=PIPELINE_IDS,
            description="The pipeline schema prefix (e.g. 'nhsn' → nhsn_versioned).",
        ),
        "version_table_name": Param(
            "main",
            type="string",
            description="Name of the versioned table (typically 'main').",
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
        params = context["params"]
        pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
        sql_path = Path(GLOBAL_CONST.BASE_SQL_PATH) / "common" / "versioning" / "metadata.sql"
        sql = PostgresHookDelphi.render_sql(sql_path, params, context)
        print(f"Refreshing metadata tables for {params['dag_schema']}_versioned.{params['version_table_name']}")
        pg_hook.run(sql)
        print("Done.")

    refresh()


refresh_metadata_tables()


@dag(
    dag_id="grant_schema_permissions",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=[GLOBAL_CONST.TAG_UTILS],
    params={
        "pipeline_id": Param(
            PIPELINE_IDS[0],
            type="string",
            enum=PIPELINE_IDS,
            description="Which pipeline's versioned schema to grant permissions on.",
        ),
        "role": Param(
            "cast_api_read",
            type="string",
            description="The Postgres role to receive SELECT privileges.",
        ),
    },
)
def grant_schema_permissions():
    @task
    def grant(**context):
        params = context["params"]
        pipeline_id = params["pipeline_id"]
        role = params["role"]
        pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
        schema = f"{pipeline_id}_versioned"

        print(f"Granting SELECT on '{schema}' and 'versioning' to role '{role}'")
        pg_hook.run(f"""
        GRANT USAGE ON SCHEMA {schema} TO {role};
        GRANT SELECT ON ALL TABLES IN SCHEMA {schema} TO {role};
        ALTER DEFAULT PRIVILEGES IN SCHEMA {schema} GRANT SELECT ON TABLES TO {role};
        -- Also grant permissions to versioning, in case the role needs to query pipeline_runs.
        GRANT USAGE ON SCHEMA versioning TO {role};
        GRANT SELECT ON ALL TABLES IN SCHEMA versioning TO {role};
        ALTER DEFAULT PRIVILEGES IN SCHEMA versioning GRANT SELECT ON TABLES TO {role};
        """)
        print("Done.")

    grant()


grant_schema_permissions()


@dag(
    dag_id="clear_run_queue",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=[GLOBAL_CONST.TAG_UTILS],
    params={
        "drop": Param(
            False,
            type="boolean",
            description="If True, DROP the run_queue table entirely. If False (default), DELETE rows.",
        ),
        "dag_id": Param(
            "",
            enum=["", *PIPELINE_IDS],
            description="If set, only delete rows matching this dag_id. Ignored when drop=True.",
        ),
        "queue_key": Param(
            "",
            description="If set, delete rows matching this queue_key (optionally scoped by dag_id). Ignored when drop=True.",
        ),
    },
)
def clear_run_queue():
    @task
    def clear(**context):
        pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
        dag_id_filter = context["params"].get("dag_id") or None
        queue_key_filter = context["params"].get("queue_key") or None
        if context["params"]["drop"]:
            print("Dropping versioning.run_queue")
            pg_hook.run("DROP TABLE IF EXISTS versioning.run_queue")
        elif queue_key_filter and dag_id_filter:
            result = pg_hook.get_first(
                "SELECT COUNT(*) FROM versioning.run_queue WHERE queue_key = %s AND dag_id = %s",
                parameters=(queue_key_filter, dag_id_filter),
            )
            count = result[0] if result else 0
            print(
                f"Deleting {count} rows from versioning.run_queue where queue_key = '{queue_key_filter}' and dag_id = '{dag_id_filter}'"
            )
            pg_hook.run(
                "DELETE FROM versioning.run_queue WHERE queue_key = %s AND dag_id = %s",
                parameters=(queue_key_filter, dag_id_filter),
            )
        elif queue_key_filter:
            result = pg_hook.get_first(
                "SELECT COUNT(*) FROM versioning.run_queue WHERE queue_key = %s", parameters=(queue_key_filter,)
            )
            count = result[0] if result else 0
            print(f"Deleting {count} rows from versioning.run_queue where queue_key = '{queue_key_filter}'")
            pg_hook.run("DELETE FROM versioning.run_queue WHERE queue_key = %s", parameters=(queue_key_filter,))
        elif dag_id_filter:
            result = pg_hook.get_first(
                "SELECT COUNT(*) FROM versioning.run_queue WHERE dag_id = %s", parameters=(dag_id_filter,)
            )
            count = result[0] if result else 0
            print(f"Deleting {count} rows from versioning.run_queue where dag_id = '{dag_id_filter}'")
            pg_hook.run("DELETE FROM versioning.run_queue WHERE dag_id = %s", parameters=(dag_id_filter,))
        else:
            result = pg_hook.get_first("SELECT COUNT(*) FROM versioning.run_queue")
            count = result[0] if result else 0
            print(f"Deleting {count} rows from versioning.run_queue")
            pg_hook.run("DELETE FROM versioning.run_queue")
        print("Done.")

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
            PIPELINE_IDS[0],
            type="string",
            enum=PIPELINE_IDS,
            description="The pipeline schema prefix (e.g. 'nhsn' → nhsn_versioned).",
        ),
        "version_table_name": Param(
            "main",
            type="string",
            description="Name of the versioned table (typically 'main').",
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
def build_versioning_indices():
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


build_versioning_indices()
