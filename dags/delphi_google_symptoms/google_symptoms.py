"""Starter code for future dags."""

import os
from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.models import Variable
from airflow.operators.python import BranchPythonOperator
from airflow.providers.amazon.aws.transfers.s3_to_sql import S3ToSqlOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from dotenv import load_dotenv

from common.notifiers.slack_notifier import SlackNotifier
from common.operators.bigquery_to_s3_operator import BigQueryToS3Operator
from common.utils.data_loading import parse_json_gz_file
from common.utils.helper_functions import determine_pull_source
from delphi_google_symptoms.utils.constants import (
    DB_META_SSET_COLTYPES,
    NUM_EXPORT_DAYS,
    PAD_DAYS,
    SOURCE_META_SYMPTOM_COLTYPES,
    SOURCE_META_SYMPTOM_COLTYPES_PANDAS,
    SOURCE_TO_DB_META_NAMES,
    SYMPTOM_COLTYPES,
    SYMPTOM_SETS_LONG,
)

load_dotenv()

DAG_ID = "google_symptoms"
AIRFLOW_HOME = os.environ["AIRFLOW_HOME"]
BASE_SQL_PATH = f"{AIRFLOW_HOME}/include/sql"
GEO_LEVEL_TO_BQ_TABLES = {"state": "symptom_search_sub_region_1_daily", "county": "symptom_search_sub_region_2_daily"}

variable_dict = Variable.get("delphi_google_symptoms", deserialize_json=True, default_var={})


@dag(
    dag_id=DAG_ID,
    schedule_interval=variable_dict.get("schedule_interval", None),
    start_date=datetime.strptime(variable_dict.get("start_date", "2017-08-15"), "%Y-%m-%d"),
    catchup=False,
    tags=["indicator"],
    dagrun_timeout=timedelta(minutes=120),
    template_searchpath=[f"{BASE_SQL_PATH}/google_symptoms", f"{BASE_SQL_PATH}/common"],
    on_success_callback=SlackNotifier("on_success_callback"),
    on_failure_callback=SlackNotifier("on_failure_callback"),
)
def google_symptoms():
    @task
    def query_dates(**context):
        """
        Produce date range to retrieve data.

        Calculate start of date range as a static offset from the end date.
        Pad date range by an additional `PAD_DAYS` days before the earliest date to
        produce data for calculating smoothed estimates.

        Parameters
        ----------
        context: The ``context`` object that can be made available as the first argument to the function
        used for computing an op or asset.
        Returns
        -------
        List[date, date]
        """
        export_end_date = datetime.strptime(context["ds"], "%Y-%m-%d")

        start_date = export_end_date - timedelta(days=NUM_EXPORT_DAYS) - timedelta(days=PAD_DAYS - 1)
        query_date_dict = {
            "start_date": start_date.strftime("%Y-%m-%d"),
            "end_date": export_end_date.strftime("%Y-%m-%d"),
        }
        ## TODO Test code
        query_date_dict["start_date"] = "2025-02-10"
        query_date_dict["end_date"] = "2025-02-18"

        return query_date_dict

    get_dates = query_dates()

    for geo_level, table_suffix in GEO_LEVEL_TO_BQ_TABLES.items():
        create_source_table = SQLExecuteQueryOperator(
            task_id=f"create_{geo_level}_source_table",
            conn_id="postgres_default",
            sql="create_source_tables.sql",
            params={"table_name": f"{geo_level}", "columns": SOURCE_META_SYMPTOM_COLTYPES, "source": DAG_ID},
        )

        determine_pull_method = BranchPythonOperator(
            task_id=f"determine_pull_method_for_{geo_level}",
            python_callable=determine_pull_source,
            op_kwargs={
                "source": DAG_ID,
                "bucket": os.getenv("AWS_S3_BUCKET"),
                "key_prefix": f"{DAG_ID}/{geo_level}_{'{{ ds_nodash }}'}",
                "pull_fresh_task_id": f"pull_{geo_level}_{DAG_ID}_from_api",
                "pull_old_task_id": f"pull_{geo_level}_{DAG_ID}_from_file",
            },
        )

        pull_google_symptoms_from_api = BigQueryToS3Operator(
            task_id=f"pull_{geo_level}_{DAG_ID}_from_api",
            aws_conn_id="aws_default",
            gcp_conn_id="gcp_conn_default",
            bigquery_sql="pull_from_bigquery.sql",
            # TODO determine what to put for filename (query date or pulled date)
            s3_bucket=os.getenv("AWS_S3_BUCKET"),
            s3_key=f"{DAG_ID}/{geo_level}_{'{{ ds_nodash }}'}.json.gz",
            params={
                "symptom_cols": ", ".join(list(SYMPTOM_COLTYPES.keys())),
                "table_suffix": table_suffix,
            },
        )

        pull_google_symptoms_from_file = S3ToSqlOperator(
            task_id=f"pull_{geo_level}_{DAG_ID}_from_file",
            s3_bucket=os.getenv("AWS_S3_BUCKET"),
            table=f"{DAG_ID}.{geo_level}_{'{{ ds_nodash }}'}",
            s3_key=f"{DAG_ID}/{geo_level}_{'{{ ds_nodash }}'}.json.gz",
            column_list=list(SOURCE_META_SYMPTOM_COLTYPES.keys()),
            sql_conn_id="postgres_default",
            aws_conn_id="aws_default",
            trigger_rule="none_failed_min_one_success",
            parser=lambda filepath: parse_json_gz_file(filepath, SOURCE_META_SYMPTOM_COLTYPES_PANDAS),
        )

        create_preprocessed_table = SQLExecuteQueryOperator(
            task_id=f"create_{geo_level}_processed_table",
            conn_id="postgres_default",
            sql="create_source_tables.sql",
            params={"table_name": f"processed_{geo_level}", "columns": DB_META_SSET_COLTYPES, "source": DAG_ID},
            trigger_rule="none_failed_min_one_success",
        )

        process_source_table = SQLExecuteQueryOperator(
            task_id=f"process_{geo_level}_tables",
            conn_id="postgres_default",
            sql="group_symptoms_by_signal.sql",
            params={
                "source_table_name": geo_level,
                "result_table_name": f"processed_{geo_level}",
                "columns": DB_META_SSET_COLTYPES,
                "source": DAG_ID,
                "signal_mapping": SYMPTOM_SETS_LONG,
                "base_column_mapping": SOURCE_TO_DB_META_NAMES,
            },
        )

        for set_name in SYMPTOM_SETS_LONG.keys():
            smoothed_col = f"{set_name}_smoothed_search"

            create_seven_day_avg_table = SQLExecuteQueryOperator(
                task_id=f"create_seven_day_avg_table_{geo_level}_{set_name}",
                conn_id="postgres_default",
                sql="create_seven_day_avg_tables.sql",
                params={
                    "table_name": f"{geo_level}_{smoothed_col}",
                    "reference_table_name": f"{geo_level}",
                    "key_cols": {
                        key: DB_META_SSET_COLTYPES[key]
                        for key in DB_META_SSET_COLTYPES.keys()
                        if key in ("geo_id", "date")
                    },
                    "smoothed_col": smoothed_col,
                    "source": DAG_ID,
                },
            )

            calculate_seven_day_avg = SQLExecuteQueryOperator(
                task_id=f"calculate_seven_day_avg_{geo_level}_{set_name}",
                conn_id="postgres_default",
                sql="calculate_seven_day_avg.sql",
                params={
                    "source_table_name": f"processed_{geo_level}",
                    "result_table_name": f"{geo_level}_{smoothed_col}",
                    "signal_col": set_name,
                    "smoothed_col": smoothed_col,
                    "source": DAG_ID,
                },
            )

            (
                pull_google_symptoms_from_api
                >> create_preprocessed_table
                >> process_source_table
                >> create_seven_day_avg_table
                >> calculate_seven_day_avg
            )
            (
                pull_google_symptoms_from_file
                >> create_preprocessed_table
                >> process_source_table
                >> create_seven_day_avg_table
                >> calculate_seven_day_avg
            )

        create_source_table >> determine_pull_method >> [pull_google_symptoms_from_api, pull_google_symptoms_from_file]

        get_dates >> pull_google_symptoms_from_api >> pull_google_symptoms_from_file


google_symptoms()

if __name__ == "__main__":
    google_symptoms().test()
