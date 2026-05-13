"""Pophive (Github) indicator pipeline."""

from datetime import datetime
from pathlib import Path

from airflow.sdk import Asset, dag, task, task_group

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_pophive.utils.constants as CONST
from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.pipeline.operators.geomap_operator import GeomapOperator
from dags.common.pipeline.operators.s3_postgres_operator import S3ToPostgresOperator
from dags.common.pipeline.operators.sql_double_template import SQLExecuteQueryDoubleOperator
from dags.common.pipeline.task_groups.versioning import make_versioning_tasks
from dags.common.pipeline.utils.helper_functions import (
    drop_temp_tables_by_pattern,
    get_asset_metadata,
    print_asset_metadata,
    resolve_config_bundle,
    run_sql,
)


@dag(
    dag_id=CONST.PIPELINE_ID,
    schedule=Asset(CONST.ASSET_NAME),
    start_date=datetime(2024, 4, 17),
    catchup=False,
    tags=[CONST.PIPELINE_ID, GLOBAL_CONST.TAG_REAL_INDICATOR, GLOBAL_CONST.TAG_ASSET_CONSUMER],
    template_searchpath=[
        f"{GLOBAL_CONST.BASE_SQL_PATH}/pophive",
        f"{GLOBAL_CONST.BASE_SQL_PATH}/common",
        f"{GLOBAL_CONST.BASE_SQL_PATH}/common/versioning",
        f"{GLOBAL_CONST.BASE_SQL_PATH}/common/geomap",
    ],
    max_active_runs=1000,
)
def pophive():
    @task(inlets=[CONST.ASSET], multiple_outputs=True)
    def resolve_pipeline_config(**context):
        """Extract all metadata from the asset event and compute derived table names."""
        triggering_asset_events = context["triggering_asset_events"]
        print_asset_metadata(triggering_asset_events, pophive_asset)
        asset_metadata = get_asset_metadata(triggering_asset_events, pophive_asset)

        overwrite_flag = asset_metadata.get("overwrite_flag", False) or CONST.RUNTIME_ENVIRONMENT in [
            "local",
            "development",
        ]
        source_date = asset_metadata.get("source_date", None)
        if source_date is None:
            raise ValueError(
                "Expected 'source_date' field in asset metadata, but it wasn't present. Check upstream asset events."
            )

        versioning_config = resolve_config_bundle(
            GLOBAL_CONST.VERSIONING_CONFIG, triggering_asset_events, pophive_asset, context
        )
        return {
            **{k: v for k, v in asset_metadata.items() if k not in versioning_config},
            "load_table_name": f"{CONST.SOURCE_TABLE_PREFIX}_{source_date}",
            "normalized_table_name": f"pull_data_normalized_{source_date}",
            "long_table_name": f"{CONST.LONG_TABLE_PREFIX}_{source_date}",
            "overwrite_flag": overwrite_flag,
            "overwrite_mode": "drop-create" if overwrite_flag else "create",
            "versioning_config": versioning_config,
        }

    config = resolve_pipeline_config()

    create_long_table = run_sql.override(task_id="create_long_table")(
        conn_id=GLOBAL_CONST.PG_CONN_ID,
        sql=Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/common/create_and_overwrite_tables.sql"),
        params={
            "source": CONST.PIPELINE_ID,
            "table_name": config["long_table_name"],
            "columns": CONST.LONG_TABLE_COLUMN_TYPES,
            "primary_keys": CONST.LONG_TABLE_PRIMARY_KEYS,
            "overwrite": config["overwrite_flag"],
        },
    )

    pull_pophive_from_s3 = S3ToPostgresOperator(
        task_id=f"pull_{CONST.PIPELINE_ID}_from_s3",
        aws_conn_id=GLOBAL_CONST.AWS_CONN_ID,
        postgres_conn_id=GLOBAL_CONST.PG_CONN_ID,
        s3_bucket=GLOBAL_CONST.AWS_S3_BUCKET,
        s3_key=config["filename"],
        postgres_table_name=f"{CONST.PIPELINE_ID}.{config['load_table_name']}",
        mode=config["overwrite_mode"],
        schema_types=CONST.COMMON_SOURCE_COLUMNS,
        trigger_rule="none_failed_min_one_success",
    )

    @task(pool="postgres_pool")
    def normalize_pophive_table(load_table_name, normalized_table_name, **context):
        hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
        hook.run_template(
            sql=Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/pophive/normalize_pophive_table.sql"),
            params={
                "source": CONST.PIPELINE_ID,
                "from_table_name": load_table_name,
                "to_table_name": normalized_table_name,
                "date_column": CONST.DATE_COLUMN_NAME,
                "signal_schema": CONST.SIGNAL_COLUMNS,
                "columns_to_check": list(CONST.SIGNAL_COLUMNS.keys()),
                "age_groups_mapping": list(CONST.AGE_GROUPS_MAP.items()),
                "key_columns": CONST.NORMALIZED_KEY_COLUMNS,
                "rename_column_mapping": list(CONST.COLUMN_RENAME_MAPPING.items()),
            },
            context=context,
        )

    normalize_pophive = normalize_pophive_table(config["load_table_name"], config["normalized_table_name"])

    # f-strings force XComArgs into Jinja template strings, which operators
    # need for params/template_fields that go through Param validation.
    geomapping_tasks = pophive_geomapping_tasks(
        GLOBAL_CONST.PG_CONN_ID, f"{config['normalized_table_name']}", f"{config['source_date']}"
    )

    # Versioning MVP.
    # 1. Create long table of all the data: signal, week_end, geo_value, fill_method, value. (done above)
    # 2. Setup versioning tables and triggers.
    # 3. Load everything from the single table into the versioned table.
    versioning_tasks = make_versioning_tasks(
        GLOBAL_CONST.PG_CONN_ID,
        CONST.PIPELINE_ID,
        schema=CONST.VERSIONING_SCHEMA,
        source_table_name=config["long_table_name"],
        report_ts_nominal=config["source_date"],
        raw_file_name=config["filename"],
        versioning_config=config["versioning_config"],
    )

    cleanup = drop_temp_tables_by_pattern(
        CONST.PIPELINE_ID, GLOBAL_CONST.PG_CONN_ID, config["drop_temp_tables"], config["source_date"]
    )

    (
        config
        >> create_long_table
        >> pull_pophive_from_s3
        >> normalize_pophive
        >> geomapping_tasks
        >> versioning_tasks["before"]
    )
    versioning_tasks["after"] >> cleanup


@task_group
def pophive_geomapping_tasks(db_conn_id: str, table_name_normalized: str, source_date_str: str):
    "Geomapping tasks for Pophive - nation, state, and HHS."

    @task_group
    def nation_tasks():
        map_nation_tasks = []
        sus_table_name = f"null_age_group_table_{source_date_str}"
        # only happens for the first 9 or drop of data where the null age group seem to reflect censored values
        sus_condition = "age_group IS NULL"
        save_suspicous_values = SQLExecuteQueryDoubleOperator(
            task_id="save_suspicous_values",
            conn_id=db_conn_id,
            sql=f"""
            DROP TABLE IF EXISTS {CONST.PIPELINE_ID}.{sus_table_name};
            DO $$
            BEGIN
                IF (SELECT COUNT(*) FROM {CONST.PIPELINE_ID}.{table_name_normalized} WHERE {sus_condition}) > 0  THEN
                    CREATE TABLE {CONST.PIPELINE_ID}.{sus_table_name} AS
                    SELECT time_value, {",".join(CONST.SIGNAL_COLUMNS)} FROM {CONST.PIPELINE_ID}.{table_name_normalized} WHERE {sus_condition};
                END IF;
            END $$;
            SELECT COUNT(1) FROM {CONST.PIPELINE_ID}.{table_name_normalized} WHERE {sus_condition};
        """,
            pool="postgres_pool",
        )

        for signal in CONST.SIGNAL_COLUMNS:
            table_name = f"{signal}__nation__{source_date_str}"
            # Extract nation-level data - use United States row if present
            map_nation = SQLExecuteQueryDoubleOperator(
                task_id=f"extract_{signal}_nation_table",
                conn_id=db_conn_id,
                sql=f"""
                    DROP TABLE IF EXISTS {CONST.PIPELINE_ID}.{table_name};
                    CREATE TABLE {CONST.PIPELINE_ID}.{table_name} AS
                    SELECT time_value, 'us' as geo_value, age_group, {signal} as val
                    FROM {CONST.PIPELINE_ID}.{table_name_normalized} data_table
                    WHERE data_table.{signal} IS NOT NULL AND data_table.geography = '00';
                """,
                pool="postgres_pool",
            )

            move_to_single_table = SQLExecuteQueryDoubleOperator(
                task_id=f"merge_{signal}_nation",
                conn_id=db_conn_id,
                sql=f"""
                    INSERT INTO {CONST.PIPELINE_ID}.{CONST.LONG_TABLE_PREFIX}_{source_date_str} (
                        signal, geo_type, geo_value, age_group, fill_method, time_value, value
                    )
                    SELECT '{signal}' as signal, 'nation' as geo_type, geo_value, age_group, 'source' as fill_method, time_value, val
                    FROM {CONST.PIPELINE_ID}.{table_name}
                    """
                + """{% if ti.xcom_pull(task_ids='pophive_geomapping_tasks.nation_tasks.save_suspicous_values')[0][0] > 0 %}where age_group is not null{% endif %};
                    """,
                pool="postgres_pool",
            )
            map_nation >> move_to_single_table
            map_nation_tasks.append(map_nation)
        save_suspicous_values >> map_nation_tasks
        return map_nation_tasks

    @task_group
    def state_tasks():
        map_state_tasks = []
        for signal, sql_type in CONST.SIGNAL_COLUMNS.items():
            # If the column is float type, then it's rate-like.
            rate_like = sql_type == "float"

            table_name = f"{signal}__state__{source_date_str}"
            # Map from state_name to state (e.g., Texas to TX). It's 1-to-1 mapping, so no aggregation is done.
            map_state = GeomapOperator(
                task_id=f"extract_state_{signal}_table",
                conn_id=db_conn_id,
                rate_like=rate_like,
                missing_fill_ave=False,
                source=CONST.PIPELINE_ID,
                from_table_name=table_name_normalized,
                to_table_name=table_name,
                from_code="state_num",
                to_code="state",
                data_col=signal,
                group_by_cols=["time_value", "age_group"],
                filter_conditions=f"data_table.{signal} IS NOT NULL AND data_table.geography <> '00'",
                from_geo_col="geography",
                crosswalk_version_id=CONST.CROSSWALK_VERSION,
                pool="postgres_pool",
            )

            move_to_single_table = SQLExecuteQueryDoubleOperator(
                task_id=f"merge_{signal}_state",
                conn_id=db_conn_id,
                sql=f"""
                    INSERT INTO {CONST.PIPELINE_ID}.{CONST.LONG_TABLE_PREFIX}_{source_date_str} (
                        signal, geo_type, geo_value, age_group, fill_method, time_value, value
                    )

                    SELECT '{signal}' as signal, 'state' as geo_type, geo_value, age_group, 'source' as fill_method, time_value, val
                    FROM {CONST.PIPELINE_ID}.{table_name};
                """,
                pool="postgres_pool",
            )
            map_state >> move_to_single_table
            map_state_tasks.append(map_state)
        return map_state_tasks

    @task_group
    def hhs_tasks():
        map_hhs_tasks = []
        for signal, sql_type in CONST.SIGNAL_COLUMNS.items():
            # If the column is float type, then it's rate-like.
            rate_like = sql_type == "float"

            @task_group(group_id=f"{signal}_tasks")
            def extract_signals():
                make_tables = []
                for fill_type in ["zero", "ave"]:
                    to_table_name = f"{signal}_f{fill_type[0]}__hhs__{source_date_str}"
                    make_geo_table_fill = GeomapOperator(
                        task_id=f"extract_hhs_{signal}_table_fill_{fill_type}",
                        conn_id=db_conn_id,
                        rate_like=rate_like,
                        missing_fill_ave=fill_type == "ave",
                        source=CONST.PIPELINE_ID,
                        from_table_name=table_name_normalized,
                        to_table_name=to_table_name,
                        from_code="state_num",
                        to_code="hhs",
                        data_col=signal,
                        group_by_cols=["time_value", "age_group"],
                        filter_conditions=f"data_table.{signal} IS NOT NULL AND data_table.geography <> '00'",
                        from_geo_col="geography",
                        crosswalk_version_id=CONST.CROSSWALK_VERSION,
                        pool="postgres_pool",
                    )
                    move_to_single_table = SQLExecuteQueryDoubleOperator(
                        task_id=f"merge_hhs_{signal}_{fill_type}",
                        conn_id=db_conn_id,
                        sql=f"""
                            INSERT INTO {CONST.PIPELINE_ID}.{CONST.LONG_TABLE_PREFIX}_{source_date_str} (
                                signal, geo_type, geo_value, age_group, fill_method, time_value, value
                            )
                            SELECT '{signal}' as signal, 'hhs' as geo_type, geo_value, age_group, '{fill_type}' as fill_method, time_value, val
                            FROM {CONST.PIPELINE_ID}.{to_table_name};
                        """,
                        pool="postgres_pool",
                    )
                    make_geo_table_fill >> move_to_single_table
                    make_tables.append(make_geo_table_fill)
                return make_tables

            map_hhs_tasks.append(extract_signals())
        return map_hhs_tasks

    across_geos = nation_tasks() + state_tasks() + hhs_tasks()
    across_geos


pophive()

if __name__ == "__main__":
    pophive().test()
