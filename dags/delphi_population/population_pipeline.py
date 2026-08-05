"""'ETL' for population data."""

import pendulum
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import BranchPythonOperator
from airflow.sdk import dag, task_group

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_population.utils.constants as CONST
from dags.common.pipeline.operators.census_operator import CensusOperator
from dags.common.pipeline.utils.helper_functions import make_create_schema_task
from dags.delphi_population.utils.population_tasks import join_years_upload_postgres


def _branch_on_s3_key(s3_key: str, key_exists_task_id: str, key_missing_task_id: str) -> str:
    hook = S3Hook(aws_conn_id=GLOBAL_CONST.AWS_CONN_ID)
    if hook.check_for_key(key=s3_key, bucket_name=GLOBAL_CONST.AWS_S3_BUCKET):
        return key_exists_task_id
    return key_missing_task_id


@dag(
    dag_id=CONST.DAG_ID,
    schedule=None,
    start_date=pendulum.DateTime(2020, 2, 1),
    catchup=False,
    tags=["rate_conversion_data", GLOBAL_CONST.TAG_UTILS],
    template_searchpath=[f"{GLOBAL_CONST.BASE_SQL_PATH}/population", f"{GLOBAL_CONST.BASE_SQL_PATH}/common"],
    max_active_runs=1,
)
def population():
    create_source_table = SQLExecuteQueryOperator(
        task_id=f"create_{CONST.DAG_ID}_table",
        conn_id=GLOBAL_CONST.PG_CONN_ID,
        sql="create_and_overwrite_tables.sql",
        params={
            "table_name": "population_yearly",
            "columns": CONST.POPULATION_COLUMNS,
            "primary_keys": CONST.KEY_COLUMNS,
            "source": CONST.DAG_ID,
        },
    )

    geo_dataset_jobs = []
    for geo in CONST.GEOS:
        for dataset_dict in CONST.DATASET_IDS:
            dataset = "_".join(list(dataset_dict.values()))

            @task_group(group_id=f"{geo[1]}_{dataset}")
            def pull_format():
                year_jobs = []
                list_of_year_filenames = []
                for year in CONST.YEARS:
                    if (dataset, geo[1], year) in CONST.MISSING:
                        continue
                    task_str = f"{geo[1]}_{dataset}.{year}"

                    @task_group(group_id=f"{year}")
                    def maybe_pull():
                        # do we already have this saved in the bucket?
                        should_pull = BranchPythonOperator(
                            task_id=f"determine_pull_method_{task_str}",
                            python_callable=_branch_on_s3_key,
                            op_kwargs={
                                "s3_key": f"{CONST.DAG_ID}/pull_data_{task_str}_{'{{ ds_nodash }}'}.csv.gz",
                                "key_exists_task_id": f"{task_str}.no_op",
                                "key_missing_task_id": f"{task_str}.pull_from_census_api",
                            },
                            do_xcom_push=False,
                        )
                        pull_data_from_api = CensusOperator(
                            task_id="pull_from_census_api",
                            census_conn_id=CONST.CENSUS_CONN_ID,
                            aws_conn_id=GLOBAL_CONST.AWS_CONN_ID,
                            dataset_ids=dataset_dict,
                            geo_level=geo,
                            geo_limit="*",
                            year=year,
                            s3_bucket=GLOBAL_CONST.AWS_S3_BUCKET,
                            s3_key=f"{CONST.DAG_ID}/pull_data_{task_str}_{'{{ ds_nodash }}'}.csv.gz",
                        )
                        # TODO this is apparently needed to allow a pass-through if the data doesn't need to be pulled
                        pull_data_from_s3 = EmptyOperator(task_id="no_op")
                        should_pull >> [pull_data_from_api, pull_data_from_s3]  # type: ignore

                    year_jobs.append(maybe_pull())
                    list_of_year_filenames.append(
                        (year, f"{CONST.DAG_ID}/pull_data_{task_str}_{'{{ ds_nodash }}'}.csv.gz"),
                    )
                joining_data = join_years_upload_postgres(
                    db_conn_id=GLOBAL_CONST.PG_CONN_ID,
                    aws_conn_id=GLOBAL_CONST.AWS_CONN_ID,
                    s3_bucket=GLOBAL_CONST.AWS_S3_BUCKET,
                    list_of_year_filenames=list_of_year_filenames,
                    geo_level=geo,
                    dataset_ids=dataset_dict,
                    schema=CONST.DAG_ID,
                    table_name=str(geo),
                )  # type: ignore
                # ignoring the ds_nodash arg b/c that is supplied to the task by airflow
                year_jobs >> joining_data  # type: ignore

            geo_dataset_jobs.append(pull_format())
    create_schemas = make_create_schema_task(CONST.DAG_ID, versioning_schema=None)
    create_schemas >> create_source_table >> geo_dataset_jobs  # type: ignore


population()

if __name__ == "__main__":
    population().test()
