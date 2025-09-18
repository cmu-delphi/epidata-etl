"""'ETL' for population data."""

import os
from datetime import timedelta

import pendulum
from airflow.decorators import dag, task_group
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import BranchPythonOperator
from dotenv import load_dotenv

from dags.common.operators.census_operator import CensusOperator
from dags.common.utils.helper_functions import determine_pull_source
from dags.delphi_population.utils.constants import (
    GEOS,
    POPULATION_COLUMNS,
    YEARS,
)
from dags.delphi_population.utils.population_tasks import join_years_upload_postgres

load_dotenv()

# Required constants, commonly used in most dags
AIRFLOW_HOME = os.environ["AIRFLOW_HOME"]
BASE_SQL_PATH = f"{AIRFLOW_HOME}/include/sql"

# connection ids
AWS_S3_BUCKET = os.getenv("AWS_S3_BUCKET")
PG_CONN_ID = "postgres_default"
AWS_CONN_ID = "aws_default"
CENSUS_CONN_ID = "census_default"

# unique-ish per dag (some may share constants)
DAG_ID = "population"
DATASET_IDS = [{"B01003_001E": "population"}]
DB_SCHEMA = "geomap"
KEY_COLUMNS = ("geo_type", "geo_value", "year")
# tuples of dataset+geo+year that aren't present in the census; these are by names in the table, not the API
MISSING = [("population", "zip", 2010), ("population", "zip", 2009)]


@dag(
    dag_id=DAG_ID,
    schedule=None,
    start_date=pendulum.DateTime(2020, 2, 1),
    catchup=False,
    tags=["indicator", "rate_conversion_data"],
    dagrun_timeout=timedelta(minutes=120),
    template_searchpath=[f"{BASE_SQL_PATH}/population", f"{BASE_SQL_PATH}/common"],
    max_active_runs=1,
)
def population():
    create_source_table = SQLExecuteQueryOperator(
        task_id=f"create_{DAG_ID}_table",
        conn_id=PG_CONN_ID,
        sql="create_and_overwrite_keyed_tables.sql",
        params={
            "table_name": "population_yearly",
            "columns": POPULATION_COLUMNS,
            "key_columns": KEY_COLUMNS,
            "source": DAG_ID,
        },
    )

    geo_dataset_jobs = []
    for geo in GEOS:
        for dataset_dict in DATASET_IDS:
            dataset = "_".join(list(dataset_dict.values()))

            @task_group(group_id=f"{geo[1]}_{dataset}")
            def pull_format():
                year_jobs = []
                list_of_year_filenames = []
                for year in YEARS:
                    if (dataset, geo[1], year) in MISSING:
                        continue
                    task_str = f"{geo[1]}_{dataset}.{year}"

                    @task_group(group_id=f"{year}")
                    def maybe_pull():
                        # do we already have this saved in the bucket?
                        should_pull = BranchPythonOperator(
                            task_id=f"determine_pull_method_{task_str}",
                            python_callable=determine_pull_source,
                            op_kwargs={
                                "key_prefix": f"{DAG_ID}/pull_data_{task_str}",
                                "pull_old_task_id": f"{task_str}.no_op",
                                "pull_fresh_task_id": f"{task_str}.pull_from_census_api",
                            },
                            do_xcom_push=False,
                        )
                        pull_data_from_api = CensusOperator(
                            task_id=f"pull_from_census_api",
                            aws_conn_id=AWS_CONN_ID,
                            s3_key=f"{DAG_ID}/pull_data_{task_str}_{'{{ ds_nodash }}'}.csv.gz",
                            dataset_ids=dataset_dict,
                            census_conn_id=CENSUS_CONN_ID,
                            geo_level=geo,
                            geo_limit="*",
                            year=year,
                        )
                        # TODO this is apparently needed to allow a pass-through if the data doesn't need to be pulled
                        pull_data_from_s3 = EmptyOperator(task_id=f"no_op")
                        should_pull >> [pull_data_from_api, pull_data_from_s3]  # type: ignore

                    year_jobs.append(maybe_pull())
                    list_of_year_filenames.append(
                        (year, f"{DAG_ID}/pull_data_{task_str}_{'{{ ds_nodash }}'}.csv.gz"),
                    )
                joining_data = join_years_upload_postgres(
                    db_conn_id=PG_CONN_ID,
                    aws_conn_id=AWS_CONN_ID,
                    s3_bucket=AWS_S3_BUCKET,
                    list_of_year_filenames=list_of_year_filenames,
                    geo_level=geo,
                    dataset_ids=dataset_dict,
                    postgres_table_name=f"{DAG_ID}.{geo}",
                )  # type: ignore
                # ignoring the ds_nodash arg b/c that is supplied to the task by airflow
                year_jobs >> joining_data  # type: ignore

            geo_dataset_jobs.append(pull_format())
    create_source_table >> geo_dataset_jobs  # type: ignore


population()

if __name__ == "__main__":
    population().test()
