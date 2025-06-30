"""'ETL' for population data."""

import os
from datetime import datetime, timedelta

from airflow.decorators import dag, task_group
from airflow.models import Variable
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from dotenv import load_dotenv

from dags.common.notifiers.slack_notifier import SlackNotifier
from dags.common.operators.census_operator import CensusOperator
from dags.common.utils.helper_functions import (
    determine_pull_source,
)
from dags.delphi_population.utils.constants import (
    DATASET_IDS,
    GEOS,
    KEY_COLUMNS,
    POPULATION_COLUMNS,
    YEARS,
)
from dags.delphi_population.utils.population_tasks import pull_s3_join_years

load_dotenv()

AIRFLOW_HOME = os.environ["AIRFLOW_HOME"]
BASE_SQL_PATH = f"{AIRFLOW_HOME}/include/sql"

# tuples of dataset+geo+year that aren't present in the census; these are by names in the table, not the API
MISSING = [("population", "zip", 2010), ("population", "zip", 2009)]
DAG_ID = "population"

DEFAULT_PARAMS = {
    "schedule_interval": "0 8 * * *",  # Daily at 8 AM
    "start_date": "2020-01-01",
    "db_conn_id": "postgres_default",
    "db_schema_name": "geomap",
    "aws_conn_id": "aws_default",
    "s3_bucket": "localdev",
    "s3_prefix": "delphi_geomap",
}
params = Variable.get("delphi_population", deserialize_json=True, default_var=DEFAULT_PARAMS)


@dag(
    dag_id=DAG_ID,
    schedule_interval=params["schedule_interval"],
    start_date=datetime.strptime(params["start_date"], "%Y-%m-%d"),
    catchup=False,
    tags=["indicator", "rate_conversion_data"],
    dagrun_timeout=timedelta(minutes=120),
    on_success_callback=SlackNotifier("on_success_callback"),
    on_failure_callback=SlackNotifier("on_failure_callback"),
    template_searchpath=[f"{BASE_SQL_PATH}/population", f"{BASE_SQL_PATH}/common"],
)
def population():
    create_source_table = SQLExecuteQueryOperator(
        task_id=f"create_{DAG_ID}_table",
        conn_id="postgres_default",
        sql="create_and_overwrite_tables.sql",
        params={
            "table_name": "population_yearly",
            "columns": POPULATION_COLUMNS,
            "key_columns": KEY_COLUMNS,
            "source": "population",
        },
    )

    geo_dataset_jobs = []
    for geo in GEOS:
        for dataset_dict in DATASET_IDS:
            dataset = "_".join(list(dataset_dict.values()))

            @task_group(group_id=f"{geo[1]}_{dataset}")
            def pull_format():
                year_jobs = []
                year_names = []
                for year in YEARS:
                    if (dataset, geo[1], year) in MISSING:
                        continue
                    task_str = f"{geo[1]}_{dataset}.{year}"

                    @task_group(
                        group_id=f"{year}",
                    )
                    def maybe_pull():
                        # do we already have this saved in the bucket?
                        should_pull = BranchPythonOperator(
                            task_id=f"determine_pull_method_{task_str}",
                            python_callable=determine_pull_source,
                            op_kwargs={
                                "key_prefix": f"{DAG_ID}/pull_data_{task_str}",
                                "pull_old_task_id": f"{task_str}.present",
                                "pull_fresh_task_id": f"{task_str}.pull_from_census_api",
                            },
                            do_xcom_push=False,
                        )
                        pull_data_from_api = CensusOperator(
                            task_id=f"pull_from_census_api",
                            aws_conn_id="aws_default",
                            s3_key=f"{DAG_ID}/pull_data_{task_str}_{'{{ ds_nodash }}'}.json.gz",
                            dataset_ids=dataset_dict,
                            census_conn_id="census_default",
                            geo_level=geo,
                            geo_limit="*",
                            year=year,
                        )
                        # TODO this is apparently needed to allow a pass-through if the data doesn't need to be pulled
                        pull_data_from_s3 = EmptyOperator(task_id=f"no op")
                        should_pull >> [pull_data_from_api, pull_data_from_s3]  # type: ignore

                    year_jobs.append(maybe_pull())
                    year_names.append(
                        f"{DAG_ID}/pull_data_{task_str}_{'{{ ds_nodash }}'}.json.gz",
                    )
                joining_data = pull_s3_join_years(
                    year_names,
                    geo,
                    dataset_dict,
                )  # type: ignore
                # ignoring the ds_nodash arg b/c that is supplied to the task by airflow
                year_jobs >> joining_data  # type: ignore

            geo_dataset_jobs.append(pull_format())
    create_source_table >> geo_dataset_jobs  # type: ignore


population()

if __name__ == "__main__":
    population().test()
