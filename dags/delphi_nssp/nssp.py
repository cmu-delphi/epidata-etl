"""indicator pipeline for nssp"""

import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow.decorators import dag
from airflow.operators.python import BranchPythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.sensors.python import PythonSensor
from dotenv import load_dotenv

from common.notifiers.slack_notifier import SlackNotifier
from common.operators.geo_mapper import GeomapOperator
from common.operators.s3_postgres_operator import S3ToPostgresOperator
from common.operators.socrata_s3_operator import SocrataToS3Operator
from common.operators.sql import JinjaParamsSQLExecuteQueryOperator
from common.utils.constants import DEFAULT_PARAMS
from common.utils.helper_functions import check_updates_socrata, determine_pull_source, get_dag_params
from delphi_nssp.utils.constants import ALL_SOCRATA_COLUMNS, SIGNALS_MAP

load_dotenv()

AIRFLOW_HOME = os.environ["AIRFLOW_HOME"]
BASE_SQL_PATH = Path(AIRFLOW_HOME) / "include" / "sql"
DAG_ID = "nssp"
params = get_dag_params("delphi_nssp", DEFAULT_PARAMS)


@dag(
    dag_id=DAG_ID,
    schedule=params["schedule"],
    start_date=datetime(2024, 4, 17),
    catchup=False,
    tags=["indicator"],
    dagrun_timeout=timedelta(minutes=120),
    on_success_callback=SlackNotifier("on_success_callback"),
    on_failure_callback=SlackNotifier("on_failure_callback"),
    template_searchpath=[
        BASE_SQL_PATH / "nssp",
        BASE_SQL_PATH / "common",
        BASE_SQL_PATH / "common" / "geomap",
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

    table_name_pulled = f"{DAG_ID}.pull_data_{'{{ ds_nodash }}'}"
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
        postgres_table_name=table_name_pulled,
        schema_types=ALL_SOCRATA_COLUMNS,
        postgres_conn_id="postgres_default",
        aws_conn_id="aws_default",
        # week_end comes in the format "2022-10-01T00:00:00.000"
        datetime_formats={"%Y-%m-%dT%H:%M:%S%.3f": "week_end"},
        mode="truncate",
        trigger_rule="none_failed_min_one_success",
    )

    fixup_nssp_table = JinjaParamsSQLExecuteQueryOperator(
        task_id="fixup_nssp_table",
        conn_id="postgres_default",
        sql="fixup_nssp_table.sql",
        params={
            "table_name": table_name_pulled,
            "columns_to_check": list(SIGNALS_MAP.keys()),
        },
    )

    map_nation = JinjaParamsSQLExecuteQueryOperator(
        task_id="extract_nation_table",
        conn_id="postgres_default",
        sql="raw_filter.sql",
        params={
            "from_table_name": table_name_pulled,
            "to_table_name": f"{DAG_ID}.nation_{'{{ ds_nodash }}'}",
            "in_geo_value": "'United States'",
            "out_geo_value": "'us'",
            "other_keys": "week_end",
            "vals": f"{', '.join(SIGNALS_MAP.keys())}",
            "filter": "dt.geography = 'United States'",
        },
    )

    map_county = JinjaParamsSQLExecuteQueryOperator(
        task_id="extract_county_table",
        conn_id="postgres_default",
        sql="filter_rename.sql",
        params={
            "from_table_name": table_name_pulled,
            "to_table_name": f"{DAG_ID}.county_{'{{ ds_nodash }}'}",
            "out_geo_value": "dt.fips",
            "column_rename": list(SIGNALS_MAP.items()),
            "other_keys": "week_end",
            "filter": "dt.county != 'All'",
        },
    )

    across_geos = [map_nation, map_county]
    for geo_res in params.get("geos"):
        # nation and state are handled differently above
        if geo_res in ["nation", "county"]:
            continue
            # TODO possibly add a sensor to auto-trigger the geo mapping portion if the relevant geo mapping tables change
            # TODO the counties in nssp are actually county_name STATE_ABBR

        if geo_res == "hhs":
            make_geo_table = GeomapOperator(
                task_id=f"extract_{geo_res}_table",
                conn_id="postgres_default",
                # county is unweighted, the rest are weighted
                normalized=True,
                data_table_name=table_name_pulled,
                to_table_name=f"{DAG_ID}.{geo_res}_{'{{ ds_nodash }}'}",
                from_code="state_name",
                to_code=geo_res,
                data_cols=list(SIGNALS_MAP.keys()),
                to_cols=list(SIGNALS_MAP.values()),
                group_by_cols=["week_end"],
                filter_conditions="dt.county = 'All' AND dt.geography != 'United States'",
                from_geo_col="geography",
            )
        else:
            make_geo_table = GeomapOperator(
                task_id=f"extract_{geo_res}_table",
                conn_id="postgres_default",
                # county is unweighted, the rest are weighted
                normalized=True,
                data_table_name=table_name_pulled,
                to_table_name=f"{DAG_ID}.{geo_res}_{'{{ ds_nodash }}'}",
                from_code="county",
                to_code=geo_res,
                data_cols=list(SIGNALS_MAP.keys()),
                to_cols=list(SIGNALS_MAP.values()),
                group_by_cols=["week_end"],
                filter_conditions="dt.county != 'All' AND dt.geography != 'United States'",
                from_geo_col="fips",
            )
        # TODO figure out way to export; this is currently in another branch

        across_geos.append(make_geo_table)

    create_nssp_table >> determine_pull_method >> [pull_nssp_from_api, pull_nssp_from_s3, check_nssp_updates]
    check_nssp_updates >> pull_nssp_from_api >> pull_nssp_from_s3 >> fixup_nssp_table >> across_geos


nssp()

if __name__ == "__main__":
    nssp().test()
