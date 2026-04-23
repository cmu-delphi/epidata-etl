"""NWSS wastewater pipeline."""

import os
from datetime import datetime
from itertools import product
from pathlib import Path

from airflow.exceptions import AirflowFailException
from airflow.sdk import Asset, dag, task, task_group

import dags.common.utils.constants as GLOBAL_CONST
import dags.delphi_nwss.utils.constants as CONST
from dags.common.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.operators.s3_postgres_operator import S3ToPostgresOperator
from dags.common.operators.sql_double_template import SQLExecuteQueryDoubleOperator
from dags.common.task_groups.versioning import make_versioning_tasks
from dags.common.utils.helper_functions import get_asset_metadata_value, run_sql

# Required constants, commonly used in most dags
RUNTIME_ENVIRONMENT = os.getenv("RUNTIME_ENVIRONMENT", "local")


@dag(
    dag_id=CONST.PIPELINE_ID,
    schedule=Asset(CONST.ASSET_NAME),
    start_date=datetime(2026, 2, 1),
    render_template_as_native_obj=True,
    catchup=False,
    tags=[GLOBAL_CONST.TAG_REAL_INDICATOR, CONST.PIPELINE_ID, GLOBAL_CONST.TAG_ASSET_CONSUMER],
    template_searchpath=[
        f"{GLOBAL_CONST.BASE_SQL_PATH}/nwss_wastewater",
        f"{GLOBAL_CONST.BASE_SQL_PATH}/common",
        f"{GLOBAL_CONST.BASE_SQL_PATH}/common/versioning",
        f"{GLOBAL_CONST.BASE_SQL_PATH}/common/geomap",
    ],
    params=GLOBAL_CONST.VERSIONING_DAG_RUN_PARAMS,
    max_active_runs=1000,
)
def nwss():
    nwss_asset = Asset(CONST.ASSET_NAME)

    @task(inlets=[nwss_asset])
    def get_s3_filename(triggering_asset_events):
        """Get the filename from the asset"""
        return get_asset_metadata_value(triggering_asset_events, nwss_asset, "filename")

    # TODO may want a task checking if this file has already been inserted
    @task(inlets=[nwss_asset])
    def get_source_date(triggering_asset_events):
        """Get the logical date, either from local context, or from the asset."""
        return get_asset_metadata_value(triggering_asset_events, nwss_asset, "source_date")

    @task(inlets=[nwss_asset])
    def get_source_type(triggering_asset_events):
        """Get the data source to use as a prefix"""
        table_prefix = get_asset_metadata_value(triggering_asset_events, nwss_asset, "metadata")
        if table_prefix not in CONST.DATASET_MAPPING.keys():
            raise AirflowFailException(f"{table_prefix} isn't one of the allowed prefixes: {CONST.SOCRATA_PREFIX}")
        return table_prefix

    @task(inlets=[nwss_asset])
    def get_overwrite_flag(triggering_asset_events):
        return get_asset_metadata_value(
            triggering_asset_events, nwss_asset, "backfill", default=False
        ) or CONST.RUNTIME_ENVIRONMENT in ["local", "development"]

    @task
    def overwrite_helper(overwrite_flag):
        """Workaround for not being able to do conditional logic on XComArgs."""
        return f"{'drop-create' if overwrite_flag else 'create'}"

    s3_filename = get_s3_filename()
    source_date_str = get_source_date()
    source_type = get_source_type()
    pull_table_name = f"{str(source_type)}_{source_date_str}"
    norm_table_name = f"{str(source_type)}_norm_{source_date_str}"
    long_table_name = f"{str(source_type)}_long_{source_date_str}"
    aux_data_table_name = f"{str(source_type)}_details_{source_date_str}"
    overwrite_flag = get_overwrite_flag()
    _overwrite_helper = overwrite_helper(overwrite_flag)

    pull_nwss_from_s3 = S3ToPostgresOperator(
        task_id=f"pull_{CONST.PIPELINE_ID}_from_s3",
        s3_bucket=GLOBAL_CONST.AWS_S3_BUCKET,
        s3_key=s3_filename,
        postgres_table_name=".".join([CONST.PIPELINE_ID, pull_table_name]),
        schema_types=None,
        mode=_overwrite_helper,
        postgres_conn_id=GLOBAL_CONST.PG_CONN_ID,
        aws_conn_id=GLOBAL_CONST.AWS_CONN_ID,
        trigger_rule="none_failed_min_one_success",
    )

    normalize_table = SQLExecuteQueryDoubleOperator(
        task_id="normalize_nwss_table",
        conn_id=GLOBAL_CONST.PG_CONN_ID,
        sql="normalize_wastewater_table.sql",
        params={
            "source": CONST.PIPELINE_ID,
            "to_table_name": norm_table_name,
            "from_table_name": pull_table_name,
            "columns": CONST.ALL_NWSS_COLUMNS,
            "signal_columns": CONST.SIGNAL_COLUMNS,
            "runtime_environment": RUNTIME_ENVIRONMENT,
        },
    )

    @task
    def validate_pcr_targets(from_table_name):
        pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
        rows = pg_hook.get_records(
            f"SELECT DISTINCT pcr_target FROM {CONST.PIPELINE_ID}.{from_table_name} WHERE pcr_target IS NOT NULL"
        )
        unknown = {row[0] for row in rows} - CONST.PCR_TARGET_SIGNAL_MAP.keys()
        if unknown:
            raise AirflowFailException(f"Unknown pcr_target values with no signal mapping: {sorted(unknown)}")

    @task(trigger_rule="all_done")
    def dont_mark_dag_as_failure_task():
        """This makes sure that the DAG's passing or failing doesn't depend on whether or not `validate_pcr_targets` passes or fails"""
        pass

    @task_group()
    def process_signal_tasks(from_table_name, source_date_str, overwrite_flag):
        create_long_table = run_sql.override(task_id="create_long_table")(
            conn_id=GLOBAL_CONST.PG_CONN_ID,
            sql=Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/common/create_and_overwrite_tables.sql"),
            params={
                "source": CONST.PIPELINE_ID,
                "table_name": long_table_name,
                "columns": CONST.SIGNAL_LONG_TABLE_COLUMNS,
                "overwrite": overwrite_flag,
                "primary_keys": CONST.LONG_TABLE_PK,
            },
        )

        create_aux_data_table = run_sql.override(task_id="create_aux_data_table")(
            conn_id=GLOBAL_CONST.PG_CONN_ID,
            sql=Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/common/create_and_overwrite_tables.sql"),
            params={
                "source": CONST.PIPELINE_ID,
                "table_name": aux_data_table_name,
                "columns": CONST.AUX_DATA_COLUMNS,
                "overwrite": overwrite_flag,
                "primary_keys": CONST.AUX_DATA_PK,
            },
        )

        pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)

        @task(pool="postgres_pool")
        def parse_signal_data(from_table_name, geo_signal_combo, **context):
            geo, signal = geo_signal_combo
            pg_hook.run_template(
                sql=Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/nwss_wastewater/parse_signal_data.sql"),
                params={
                    "pipeline_id": CONST.PIPELINE_ID,
                    "to_table_name": long_table_name,
                    "from_table_name": from_table_name,
                    "geo_type": geo,
                    "geo_col": CONST.GEOS[geo],
                    "time_col": CONST.DATE_COLUMN_NAME,
                    "signal": f"{signal}",
                    "source_date_str": source_date_str,
                    "unique_cols": CONST.LONG_TABLE_PK,
                    "pcr_target_map": CONST.PCR_TARGET_SIGNAL_MAP,
                },
                context=context,
            )

        insert_long_table = parse_signal_data.partial(from_table_name=from_table_name).expand(
            geo_signal_combo=list(product(CONST.GEOS.keys(), CONST.SIGNAL_COLUMNS))
        )

        create_long_table >> insert_long_table

        @task(pool="postgres_pool")
        def populate_aux_data(from_table_name, **context):
            pg_hook.run_template(
                sql=Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/nwss_wastewater/parse_aux_data.sql"),
                params={
                    "pipeline_id": CONST.PIPELINE_ID,
                    "to_table_name": aux_data_table_name,
                    "from_table_name": from_table_name,
                    "geo_col": CONST.GEOS["sewershed"],
                    "time_col": CONST.DATE_COLUMN_NAME,
                    "value_columns": CONST.AUX_DATA_VALUE_COLUMNS_TYPED,
                },
                context=context,
            )

        populate_details_task = populate_aux_data(from_table_name=from_table_name)
        create_aux_data_table >> populate_details_task

    pcr_target_check = validate_pcr_targets(from_table_name=norm_table_name)
    dont_mark_dag_as_failure = dont_mark_dag_as_failure_task()

    process_tasks = process_signal_tasks(
        from_table_name=norm_table_name,
        source_date_str=source_date_str,
        overwrite_flag=overwrite_flag,
    )

    signal_versioning_tasks = make_versioning_tasks.override(group_id="signal_versioning")(
        GLOBAL_CONST.PG_CONN_ID,
        CONST.PIPELINE_ID,
        column_types=CONST.SIGNAL_LONG_TABLE_COLUMNS,
        primary_keys=CONST.LONG_TABLE_PK,
        source_table_name=long_table_name,
        report_ts_nominal=source_date_str,
        raw_file_name=f"{s3_filename}",
        value_columns=CONST.SIGNAL_VALUE_COLUMNS,
        version_table_name="main",
    )

    aux_data_versioning_tasks = make_versioning_tasks.override(group_id="aux_data_versioning")(
        GLOBAL_CONST.PG_CONN_ID,
        CONST.PIPELINE_ID,
        column_types=CONST.AUX_DATA_COLUMNS,
        primary_keys=CONST.AUX_DATA_PK,
        source_table_name=aux_data_table_name,
        report_ts_nominal=source_date_str,
        raw_file_name=f"{s3_filename}",
        value_columns=CONST.AUX_DATA_VALUE_COLUMNS,
        version_table_name="aux_data",
        metadata_keys=None,
    )

    ([source_date_str, source_type, _overwrite_helper] >> pull_nwss_from_s3 >> normalize_table)
    normalize_table >> pcr_target_check >> dont_mark_dag_as_failure
    (normalize_table >> process_tasks >> signal_versioning_tasks["after"])
    process_tasks >> aux_data_versioning_tasks["after"]


nwss()
