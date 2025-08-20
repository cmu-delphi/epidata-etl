"""Starter code for future dags."""

import os
from datetime import datetime, timedelta

import pendulum
from airflow.decorators import dag, task
from airflow.models import Variable
from airflow.models.baseoperator import chain
from airflow.operators.python import BranchPythonOperator
from airflow.providers.amazon.aws.transfers.s3_to_sql import S3ToSqlOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from dotenv import load_dotenv

from common.operators.geomap_operator import GeomapOperator
from dags.common.operators.bigquery_to_s3_operator import BigQueryToS3Operator
from dags.common.utils.data_loading import parse_json_gz_file
from dags.common.utils.helper_functions import determine_pull_source
from dags.delphi_google_symptoms.utils.constants import (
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
# These give a "to_code": "from_code" map.
GEO_AGG_LEVELS = {
    "county": "county",
    "cbsa": "county",
    "hrr": "county",
    "hhs": "county",
    "state": "state",
    "nation": "state",
}
CROSSWALK_VERSION = 20250709

variable_dict = Variable.get("delphi_google_symptoms", deserialize_json=True, default_var={})


@dag(
    dag_id=DAG_ID,
    schedule=variable_dict.get("schedule", None),
    start_date=datetime.strptime(variable_dict.get("start_date", "2017-08-15"), "%Y-%m-%d"),
    catchup=False,
    tags=["indicator"],
    dagrun_timeout=timedelta(minutes=120),
    template_searchpath=[
        f"{BASE_SQL_PATH}/google_symptoms",
        f"{BASE_SQL_PATH}/common",
        f"{BASE_SQL_PATH}/common/geomap",
    ],
)
def google_symptoms():
    @task
    def query_dates(ds_nodash):
        """
        Produce date range to retrieve data.

        Calculate start of date range as a static offset from the end date.
        Pad date range by an additional `PAD_DAYS` days before the earliest date to
        produce data for calculating smoothed estimates.

        Parameters
        ----------
        context: The ``context`` object that can be made available as the first
        argument to the function used for computing an op or asset.

        Returns
        -------
        List[date, date]
        """
        export_end_date = pendulum.parse(ds_nodash)

        start_date = export_end_date.subtract(days=NUM_EXPORT_DAYS + PAD_DAYS - 1)
        query_date_dict = {
            "start_date": start_date.format("YYYY-MM-DD"),
            "end_date": export_end_date.format("YYYY-MM-DD"),
        }
        # TODO: Fix data to February. Figure out Airflow range handling.
        query_date_dict["start_date"] = "2025-02-10"
        query_date_dict["end_date"] = "2025-02-18"

        return query_date_dict

    get_dates = query_dates()

    # Turns out that Postgres schema creation can have race conditions, so do it
    # first (outside parallel tasks). See
    # https://stackoverflow.com/questions/29900845/create-schema-if-not-exists-raises-duplicate-key-error
    create_schema = SQLExecuteQueryOperator(
        task_id=f"create_{DAG_ID}_schema",
        conn_id="postgres_default",
        sql=f"""
            CREATE SCHEMA IF NOT EXISTS {DAG_ID};
        """,
    )

    # Pull data from API or file to Postgres. Create symptom set indicators.
    normalize_tasks = []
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
            # TODO decide what date to use in filename, query date or pulled date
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

        create_normalized_table = SQLExecuteQueryOperator(
            task_id=f"create_{geo_level}_normalized_table",
            conn_id="postgres_default",
            sql="create_source_tables.sql",
            params={"table_name": f"processed_{geo_level}", "columns": DB_META_SSET_COLTYPES, "source": DAG_ID},
            trigger_rule="none_failed_min_one_success",
        )

        normalize_source_table = SQLExecuteQueryOperator(
            task_id=f"normalize_{geo_level}_table",
            conn_id="postgres_default",
            sql="normalize_google_symptoms_table.sql",
            params={
                "source_table_name": geo_level,
                "result_table_name": f"processed_{geo_level}",
                "columns": DB_META_SSET_COLTYPES,
                "source": DAG_ID,
                "signal_mapping": SYMPTOM_SETS_LONG,
                "base_column_mapping": SOURCE_TO_DB_META_NAMES,
            },
        )
        (
            create_schema
            >> create_source_table
            >> determine_pull_method
            >> [pull_google_symptoms_from_api, pull_google_symptoms_from_file]
        )
        (
            get_dates
            >> pull_google_symptoms_from_api
            >> pull_google_symptoms_from_file
            >> create_normalized_table
            >> normalize_source_table
        )
        normalize_tasks.append(normalize_source_table)

    # Use a dummy task to make sure all pull tasks complete before proceeding.
    @task
    def synchronize():
        pass

    finish_normalize_tasks = synchronize()
    chain(normalize_tasks, finish_normalize_tasks)

    # Transformations.
    ds_nodash_str = "{{ ds_nodash }}"
    for to_code, from_code in GEO_AGG_LEVELS.items():
        # Geo aggregation.
        # TODO: This is an MVP of geo aggregation. All the table management stuff is
        # getting pretty messy. Not to mention that aggregated geo levels split
        # into fill_zero and fill_ave, whereas the geo levels delivered by the
        # source are not split. This causes a naming inconsistency and hard to
        # handle in a single loop.

        for signal in SYMPTOM_SETS_LONG.keys():
            task_id = f"geomap_{to_code}_{signal}"
            to_table_name = f"{DAG_ID}.{signal}_{to_code}"
            from_table_name = f"{DAG_ID}.processed_{from_code}"
            if (from_code == "state" and to_code == "state") or (from_code == "county" and to_code == "county"):
                # This is the simple case, where we just need to move the data
                # from one table to another.
                geomap_task = SQLExecuteQueryOperator(
                    task_id=task_id,
                    conn_id="postgres_default",
                    sql=f"""
                        DROP TABLE IF EXISTS {to_table_name}_{ds_nodash_str};
                        CREATE TABLE {to_table_name}_{ds_nodash_str} AS
                        SELECT
                            geo_value,
                            date,
                            {signal}
                        FROM {from_table_name}_{ds_nodash_str}
                        ORDER BY geo_value, date DESC;
                    """,
                )
            else:
                geomap_task = GeomapOperator(
                    task_id=task_id,
                    conn_id="postgres_default",
                    rate_like=True,
                    missing_fill_ave=True,
                    from_table_name=from_table_name,
                    to_table_name=to_table_name,
                    from_code="state_abbr" if from_code == "state" else "county",
                    to_code=to_code,
                    data_col=signal,
                    group_by_cols=["date"],
                    from_geo_col="geo_value",
                    crosswalk_version_id=CROSSWALK_VERSION,
                )

            smoothed_col = f"{signal}_smoothed"
            calculate_seven_day_avg = SQLExecuteQueryOperator(
                task_id=f"calculate_seven_day_avg_{to_code}_{signal}",
                conn_id="postgres_default",
                sql="calculate_seven_day_avg.sql",
                params={
                    "source_table_name": f"{signal}_{to_code}",
                    "result_table_name": f"{smoothed_col}_{to_code}",
                    "signal_col": signal,
                    "smoothed_col": smoothed_col,
                    "source": DAG_ID,
                },
            )

            (finish_normalize_tasks >> geomap_task >> calculate_seven_day_avg)


google_symptoms()

if __name__ == "__main__":
    google_symptoms().test()
