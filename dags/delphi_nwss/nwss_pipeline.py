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
from dags.common.utils.helper_functions import get_asset

# Required constants, commonly used in most dags
RUNTIME_ENVIRONMENT = os.getenv("RUNTIME_ENVIRONMENT", "local")


@dag(
    dag_id=CONST.PIPELINE_ID,
    schedule=Asset(CONST.ASSET_NAME),
    start_date=datetime(2026, 2, 1),
    render_template_as_native_obj=True,
    catchup=False,
    tags=[GLOBAL_CONST.TAG_REAL_INDICATOR, "nwss", GLOBAL_CONST.TAG_ASSET_CONSUMER],
    template_searchpath=[
        f"{GLOBAL_CONST.BASE_SQL_PATH}/nwss_wastewater",
        f"{GLOBAL_CONST.BASE_SQL_PATH}/common",
        f"{GLOBAL_CONST.BASE_SQL_PATH}/common/versioning",
        f"{GLOBAL_CONST.BASE_SQL_PATH}/common/geomap",
    ],
    params={**GLOBAL_CONST.VERSIONING_DAG_RUN_PARAMS},
    max_active_runs=1000,
)
def nwss():
    nwss_asset = Asset(CONST.ASSET_NAME)

    @task(inlets=[nwss_asset])
    def get_s3_filename(triggering_asset_events):
        """Get the filename from the asset"""
        return get_asset(triggering_asset_events, nwss_asset, "filename")

    # TODO may want a task checking if this file has already been inserted
    @task(inlets=[nwss_asset])
    def get_source_date(triggering_asset_events):
        """Get the logical date, either from local context, or from the asset."""
        return get_asset(triggering_asset_events, nwss_asset, "source_date")

    @task(inlets=[nwss_asset])
    def get_delphi_ts(triggering_asset_events):
        """Get the current date, either from local context, or from the asset."""
        return get_asset(triggering_asset_events, nwss_asset, "delphi_ts")

    @task(inlets=[nwss_asset])
    def get_source_type(triggering_asset_events):
        """Get the data source to use as a prefix"""
        table_prefix = get_asset(triggering_asset_events, nwss_asset, "metadata")
        if table_prefix not in CONST.DATASET_MAPPING.keys():
            raise AirflowFailException(f"{table_prefix} isn't one of the allowed prefixes: {CONST.SOCRATA_PREFIX}")
        return table_prefix

    s3_filename = get_s3_filename()
    delphi_ts = get_delphi_ts()
    source_date_str = get_source_date()
    source_type = get_source_type()
    pull_table_name = f"{str(source_type)}_{source_date_str}"
    norm_table_name = f"{str(source_type)}_norm_{source_date_str}"
    long_table_name = f"{str(source_type)}_long_{source_date_str}"

    create_pull_table = SQLExecuteQueryDoubleOperator(
        task_id="create_pull_table",
        conn_id=GLOBAL_CONST.PG_CONN_ID,
        sql="create_and_overwrite_tables.sql",
        params={
            "source": CONST.PIPELINE_ID,
            "table_name": pull_table_name,
            "columns": CONST.ALL_NWSS_COLUMNS,
            "runtime_environment": RUNTIME_ENVIRONMENT,
            # "primary_keys": ["wwtp_jurisdiction", "sewershed_id"]
        },
    )

    create_long_table = SQLExecuteQueryDoubleOperator(
        task_id="create_long_table",
        conn_id=GLOBAL_CONST.PG_CONN_ID,
        sql="create_and_overwrite_tables.sql",
        params={
            "source": CONST.PIPELINE_ID,
            "table_name": long_table_name,
            "columns": CONST.LONG_TABLE_COLUMNS,
            "runtime_environment": RUNTIME_ENVIRONMENT,
            # "primary_keys": ["signal", "geo_type", "geo_value", "fill_method", "time_value", "unit"],
        },
    )

    pull_nwss_from_s3 = S3ToPostgresOperator(
        task_id=f"pull_{CONST.PIPELINE_ID}_from_s3",
        s3_bucket=GLOBAL_CONST.AWS_S3_BUCKET,
        s3_key=s3_filename,
        postgres_table_name=".".join([CONST.PIPELINE_ID, pull_table_name]),
        schema_types=None,
        postgres_conn_id=GLOBAL_CONST.PG_CONN_ID,
        aws_conn_id=GLOBAL_CONST.AWS_CONN_ID,
        mode="append",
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
            "signal_columns": list(CONST.SIGNAL_COLUMNS.keys()),
            "runtime_environment": RUNTIME_ENVIRONMENT,
        },
    )

    @task
    def generate_geo_signal_combo(from_table_name):
        pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
        sql = f"select distinct {','.join(CONST.FILTER_SIGNAL_COLUMNS)} from {CONST.PIPELINE_ID}.{from_table_name}"
        results = pg_hook.get_records(sql=sql)
        print(results)
        geo_signal_list = []
        for source_units in results:
            print(source_units)
            signal_list = list(CONST.SIGNAL_COLUMNS.keys())
            geo_signal_list.extend(product(signal_list, list(CONST.GEOS.items()), [source_units]))
        print(geo_signal_list)
        return geo_signal_list

    geo_signal_list = generate_geo_signal_combo(from_table_name=norm_table_name)

    @task_group()
    def process_signal_tasks(source_type, from_table_name, source_date_str, geo_signal_list):
        pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)

        @task(pool="postgres_pool")
        def parse_signal_data(source_type, from_table_name, geo_signal_combo, **context):
            signal, geo_dict, source_unit = geo_signal_combo
            data_source, unit = source_unit
            method = unit.split("/")[1].replace(" ", "_")[2:]
            pg_hook.run_template(
                # TODO fix bug #593
                sql=Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/nwss_wastewater/process_signal_data.sql"),
                params={
                    "source": CONST.PIPELINE_ID,
                    "from_table_name": from_table_name,
                    "to_table_name": f"{source_type}_{signal}_{CONST.METHOD_DICT[method]}_{data_source}__{geo_dict[0]}",
                    "geo_col": geo_dict[1],
                    "date_col": CONST.DATE_COLUMN_NAME,
                    "signal": f"{signal}",
                    "filter_stmt": f"{CONST.FILTER_SIGNAL_COLUMNS[0]} = '{data_source}' and "
                    f"{CONST.FILTER_SIGNAL_COLUMNS[1]} = '{unit}'",
                },
                context=context,
            )
            return f"{source_type}_{signal}_{CONST.METHOD_DICT[method]}_{data_source}__{geo_dict[0]}"

        @task(pool="postgres_pool")
        def process_signal_data(table_name):
            # dry sludge shouldn't have a flow rate associated, but there are small amount with non-null values
            # less than 1% of the data is not null
            sql = f"DELETE FROM {CONST.PIPELINE_ID}.{table_name} WHERE val IS NULL;"
            pg_hook.run(sql=sql)

        @task(pool="postgres_pool")
        def long_table_insert(source_type, source_date_str, geo_signal_combo, **context):
            signal, geo_dict, source_unit = geo_signal_combo
            data_source, unit = source_unit
            method = unit.split("/")[1].replace(" ", "_")[2:]
            pg_hook.run_template(
                sql="""
            INSERT INTO {{ params.pipeline_id }}.{{ params.long_table_name }}(
                signal, geo_type, geo_value, fill_method, time_value, value
            )
            SELECT
            '{{ params.signal }}_{{ params.method }}_{{ params.data_source }}' as signal, '{{ params.geo_dict[0] }}' as geo_type, geo_id as geo_value, 'source' as fill_method, time_value as time_value, val
            FROM
            {{ params.pipeline_id }}.{{ params.source_type }}_{{ params.signal }}_{{ params.method }}_{{ params.data_source }}__{{ params.geo_dict[0] }}
            """,
                params={
                    "pipeline_id": CONST.PIPELINE_ID,
                    "source_type": source_type,
                    "source_date_str": source_date_str,
                    "method": CONST.METHOD_DICT[method],
                    "geo_dict": geo_dict,
                    "data_source": data_source,
                    "date_col": CONST.DATE_COLUMN_NAME,
                    "signal": f"{signal}",
                    "long_table_name": long_table_name,
                },
                context=context,
            )

        signal_tables = parse_signal_data.partial(source_type=source_type, from_table_name=from_table_name).expand(
            geo_signal_combo=geo_signal_list
        )
        process_signal_data.partial().expand(table_name=signal_tables) >> long_table_insert.partial(
            source_type=source_type,
            source_date_str=source_date_str,
        ).expand(geo_signal_combo=geo_signal_list)

    process_tasks = process_signal_tasks(
        source_type=source_type,
        from_table_name=norm_table_name,
        source_date_str=source_date_str,
        geo_signal_list=geo_signal_list,
    )

    versioning_tasks = make_versioning_tasks(
        GLOBAL_CONST.PG_CONN_ID,
        CONST.PIPELINE_ID,
        column_types={
            "signal": "VARCHAR(255)",
            "geo_type": "VARCHAR(255)",
            "geo_value": "VARCHAR(255)",
            "fill_method": "VARCHAR(255)",
            "time_value": "DATE",
            "value": "DOUBLE PRECISION",
        },
        primary_keys=["signal", "geo_type", "geo_value", "fill_method", "time_value"],
        source_table_name=f"{long_table_name}",
        report_ts_nominal=source_date_str,
        raw_file_name=s3_filename,
        value_columns=["value"],
    )

    (
        [source_date_str, source_type]
        >> create_pull_table
        >> create_long_table
        >> pull_nwss_from_s3
        >> normalize_table
        >> geo_signal_list
        >> process_tasks
        >> versioning_tasks["after"]
    )


nwss()
