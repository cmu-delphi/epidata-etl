"""indicator pipeline for nssp"""

import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow.decorators import dag, task_group
from airflow.operators.python import BranchPythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.standard.sensors.python import PythonSensor
from dotenv import load_dotenv

from dags.common.operators.geomap_operator import GeomapOperator
from dags.common.operators.s3_postgres_operator import S3ToPostgresOperator
from dags.common.operators.socrata_s3_operator import SocrataToS3Operator
from dags.common.utils.constants import DEFAULT_PARAMS
from dags.common.utils.helper_functions import check_updates_socrata, determine_pull_source, get_dag_params
from dags.delphi_nssp.utils.constants import ALL_SOCRATA_COLUMNS, SIGNALS_MAP

load_dotenv()

AIRFLOW_HOME = os.environ["AIRFLOW_HOME"]
BASE_SQL_PATH = Path(AIRFLOW_HOME) / "include" / "sql"
DAG_ID = "nssp"
CROSSWALK_VERSION = 20250709
params = get_dag_params("delphi_nssp", DEFAULT_PARAMS)


@dag(
    dag_id=DAG_ID,
    schedule=params["schedule"],
    start_date=datetime(2024, 4, 17),
    catchup=False,
    tags=["indicator"],
    dagrun_timeout=timedelta(minutes=120),
    # TODO: So on deploy, we run into memory issues when all the geo tasks run
    # together. Using max_active_tis_per_dag=1 on GeomapOperator doesn't do
    # enough, since they still run in parallel. This is a blunt way to limit
    # task concurrency. If your local machine has plenty of memory, you may
    # comment this out to speed up DAG execution.
    max_active_tasks=1,
    template_searchpath=[
        str(BASE_SQL_PATH / "nssp"),
        str(BASE_SQL_PATH / "common"),
        str(BASE_SQL_PATH / "common" / "geomap"),
    ],
)
def nssp():
    # TODO this solution does not account for race conditions
    check_nssp_updates = PythonSensor(
        task_id=f"check_{DAG_ID}_updates",
        python_callable=check_updates_socrata,
        op_kwargs={"dataset_id": params["dataset_id"]},
        mode="reschedule",
        timeout=60 * 10,
    )
    create_nssp_table = SQLExecuteQueryOperator(
        task_id="create_nssp_table",
        conn_id="postgres_default",
        sql="create_source_tables.sql",
        params={
            "table_name": "pull_data",
            "columns": ALL_SOCRATA_COLUMNS,
            "source": DAG_ID,
        },
    )

    table_name_pulled = f"{DAG_ID}.pull_data"
    determine_pull_method = BranchPythonOperator(
        task_id="determine_pull_method",
        python_callable=determine_pull_source,
        op_kwargs={
            "source": DAG_ID,
            "bucket": os.getenv("AWS_S3_BUCKET"),
            "key_prefix": f"{DAG_ID}/pull_data_{'{{ ds_nodash }}'}",
            "pull_old_task_id": f"pull_{DAG_ID}_from_s3",
        },
        do_xcom_push=False,
    )

    pull_nssp_from_api = SocrataToS3Operator(
        task_id=f"pull_{DAG_ID}_from_api",
        dataset_id=params["dataset_id"],
        s3_bucket=os.getenv("AWS_S3_BUCKET"),
        s3_key=f"{DAG_ID}/pull_data_{'{{ ds_nodash }}'}.json.gz",
        aws_conn_id="aws_default",
        trigger_rule="none_failed_min_one_success",
    )
    pull_nssp_from_s3 = S3ToPostgresOperator(
        task_id=f"pull_{DAG_ID}_from_s3",
        s3_bucket=os.getenv("AWS_S3_BUCKET"),
        s3_key=f"{DAG_ID}/pull_data_{'{{ ds_nodash }}'}.json.gz",
        postgres_table_name=table_name_pulled + "_{{ ds_nodash }}",
        schema_types=ALL_SOCRATA_COLUMNS,
        postgres_conn_id="postgres_default",
        aws_conn_id="aws_default",
        # week_end comes in the format "2022-10-01T00:00:00.000"
        datetime_formats={"%Y-%m-%dT%H:%M:%S%.3f": "week_end"},
        mode="truncate",
        trigger_rule="none_failed_min_one_success",
    )

    # TODO: Standardize this across DAGs?
    table_name_normalized = f"{DAG_ID}.pull_data_normalized"
    normalize_nssp_table = SQLExecuteQueryOperator(
        task_id="normalize_nssp_table",
        conn_id="postgres_default",
        sql="normalize_nssp_table.sql",
        params={
            "from_table_name": table_name_pulled,
            "to_table_name": table_name_normalized,
            "signals_map": list(SIGNALS_MAP.items()),
            "columns_to_check": list(SIGNALS_MAP.values()),
        },
    )
    geomapping_tasks = nssp_geomapping_tasks(table_name_normalized)

    create_nssp_table >> determine_pull_method >> [pull_nssp_from_api, pull_nssp_from_s3, check_nssp_updates]
    check_nssp_updates >> pull_nssp_from_api >> pull_nssp_from_s3 >> normalize_nssp_table >> geomapping_tasks


@task_group
def nssp_geomapping_tasks(table_name_normalized: str):
    "Geomapping tasks for NSSP."
    # Insert ds_nodash into f-strings, to avoid them dropping the curly braces.
    ds_nodash_str = "{{ ds_nodash }}"

    # TODO: Our schema isn't consistent. The nation and state tables contain every signal
    # in a single table, but the rest of the geographies have a table for each signal.
    # We should standardize this.

    # Since national-level data is already present in the data, we just need to
    # filter out the state and county data.
    map_nation = SQLExecuteQueryOperator(
        task_id="extract_nation_table",
        conn_id="postgres_default",
        sql=f"""
            DROP TABLE IF EXISTS {DAG_ID}.nation_{ds_nodash_str};
            CREATE TABLE {DAG_ID}.nation_{ds_nodash_str} AS
            SELECT week_end, 'us' as geo_value, {", ".join(SIGNALS_MAP.values())}
            FROM {table_name_normalized}_{ds_nodash_str} data_table
            WHERE data_table.geography = 'United States'
            ORDER BY geo_value, week_end DESC;
        """,
    )

    # Since county-level data is already present in the data, we just need to
    # filter out the state and national data.
    map_county = SQLExecuteQueryOperator(
        task_id="extract_county_table",
        conn_id="postgres_default",
        sql=f"""
            DROP TABLE IF EXISTS {DAG_ID}.county_{ds_nodash_str};
            CREATE TABLE {DAG_ID}.county_{ds_nodash_str} AS
            SELECT week_end, data_table.fips as geo_value, {", ".join(SIGNALS_MAP.values())}
            FROM {table_name_normalized}_{ds_nodash_str} data_table
            WHERE data_table.county != 'All' AND data_table.geography != 'United States'
            ORDER BY geo_value, week_end DESC;
        """,
    )

    across_geos = [map_nation, map_county]
    for geo_res in params.get("geos", []):
        # Nation and county are already handled above
        if geo_res in ["nation", "county"]:
            continue
            # TODO possibly add a sensor to auto-trigger the geo mapping portion if the relevant geo mapping tables change
        elif geo_res == "hhs":
            from_code = "state_name"
            filter_condition = "data_table.county = 'All' AND data_table.geography != 'United States'"
            from_geo_col = "geography"
        else:
            from_code = "county"
            filter_condition = "data_table.county != 'All' AND data_table.geography != 'United States'"
            from_geo_col = "fips"

        for signal in SIGNALS_MAP.values():
            make_geo_table_fill_zero = GeomapOperator(
                task_id=f"extract_{geo_res}_{signal}_table_fill_zero",
                conn_id="postgres_default",
                rate_like=True,
                missing_fill_ave=False,
                from_table_name=table_name_normalized,
                to_table_name=f"{DAG_ID}.{signal}_{geo_res}_fill_zero",
                from_code=from_code,
                to_code=geo_res,
                data_col=signal,
                group_by_cols=["week_end"],
                filter_conditions=filter_condition,
                from_geo_col=from_geo_col,
                crosswalk_version_id=CROSSWALK_VERSION,
            )
            make_geo_table_fill_ave = GeomapOperator(
                task_id=f"extract_{geo_res}_{signal}_table_fill_ave",
                conn_id="postgres_default",
                rate_like=True,
                missing_fill_ave=True,
                from_table_name=table_name_normalized,
                to_table_name=f"{DAG_ID}.{signal}_{geo_res}_fill_ave",
                from_code=from_code,
                to_code=geo_res,
                data_col=signal,
                group_by_cols=["week_end"],
                filter_conditions=filter_condition,
                from_geo_col=from_geo_col,
                crosswalk_version_id=CROSSWALK_VERSION,
            )
            across_geos.append(make_geo_table_fill_zero)
            across_geos.append(make_geo_table_fill_ave)

    across_geos


nssp()

if __name__ == "__main__":
    nssp().test()
