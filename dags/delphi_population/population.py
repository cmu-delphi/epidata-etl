"""'ETL' for population data."""

import io
from datetime import datetime, timedelta
from pathlib import Path

import polars as pl
from airflow.decorators import dag, task, task_group
from airflow.models import Variable
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from census import Census
from dotenv import load_dotenv

from dags.common.notifiers.slack_notifier import SlackNotifier
from dags.common.operators.census_operator import CensusOperator
from dags.common.utils.database_management import upload_streaming_csv_to_postgres
from dags.common.utils.helper_functions import (
    decompress_s3,
    determine_pull_source,
)

load_dotenv()

PROJ_DIR = Path(__file__).resolve().parent.parent.parent
BASE_SQL_PATH = f"{PROJ_DIR}/include/sql"

DATASET_IDS = [{"B01003_001E": "population"}]
GEOS = [
    ["us", "nation"],
    ["region", "hhs"],
    ["state", "state"],
    ["metropolitan statistical area/micropolitan statistical area", "msa"],
    ["county", "county"],
    ["zip code tabulation area", "zip"],
]
POPULATION_COLUMNS = {
    "geo_type": "varchar(10)",
    "geo_value": "varchar(10)",
    "year": "int4",
    "population": "float",
}
KEY_COLUMNS = ("geo_type", "geo_value", "year")
# tuples of dataset+geo+year that aren't present in the census; these are by names in the table, not the API
MISSING = [("population", "zip", 2010), ("population", "zip", 2009)]
DAG_ID = "population"
cen = Census("foo")
# for debugging purposes; some earlier years have different formats
# YEARS = (2023, 2022, 2015)
YEARS = cen.acs5.years

params = Variable.get("delphi_population", deserialize_json=True)


@dag(
    dag_id=DAG_ID,
    schedule_interval=params["schedule_interval"],
    start_date=datetime.strptime(params["start_date"], "%Y-%m-%d"),
    catchup=False,
    tags=["indicator"],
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
                        pull_data_from_s3 = EmptyOperator(task_id=f"present")
                        should_pull >> [pull_data_from_api, pull_data_from_s3]  # type: ignore

                    year_jobs.append(maybe_pull())
                    year_names.append(
                        f"{DAG_ID}/pull_data_{task_str}_{'{{ ds_nodash }}'}.json.gz",
                    )
                joining_data = join_across_years(
                    year_names,
                    geo,
                    dataset_dict,
                )  # type: ignore
                # ignoring the ds_nodash arg b/c that is supplied to the task by airflow
                year_jobs >> joining_data  # type: ignore

            geo_dataset_jobs.append(pull_format())
    create_source_table >> geo_dataset_jobs  # type: ignore


@task(trigger_rule="none_failed_or_skipped")
def join_across_years(
    list_of_year_filenames: list[str],
    geo_level: tuple[str, str],
    dataset_ids: dict[str, str],
    ds_nodash: str,
    load: bool = True,
):
    """join multiple years of census results into a normalized DataFrame

    :param list_of_year_filenames: a list of tuples of the form (year, json_result), as created by a CensusOperator
    :param geo_level: the geo level used
    :param dataset_ids: the dictionary of dataset name mappings
    load: whether to return or load the value into postgres
    """
    list_of_year_results = [decompress_s3(filename) for filename in list_of_year_filenames]
    polars_results = []
    # translate each result into a DataFrame and add a year column
    for year_res in list_of_year_results:
        year, res = year_res
        single_polars = pl.from_dicts(res).with_columns(pl.lit(year).alias("year"))
        if geo_level[0] == "zip code tabulation area":
            single_polars = single_polars.drop("state", strict=False)
        polars_results.append(single_polars)
    yearly_pop = pl.concat(polars_results)
    # county data separates the fips into separate columns, so we concatinate
    if geo_level[0] == "county":
        yearly_pop = yearly_pop.with_columns(county=pl.col("state") + pl.col("county")).drop("state")
    # rename the data columns, and "lengthen" the `geo_level` into a separate column
    yearly_pop = (
        yearly_pop.rename(dataset_ids)
        .rename({geo_level[0]: "geo_value"})
        .with_columns(geo_type=pl.lit(geo_level[1]))
        .sort(["geo_value", "year"])
        .select("geo_type", "geo_value", "year", "population")
    )
    if load:
        # convert polars df to a csv stream and COPY
        byte_stream = io.BytesIO()
        yearly_pop.write_csv(byte_stream)
        byte_stream.seek(0)
        upload_streaming_csv_to_postgres(
            byte_stream,
            "postgres_default",
            "population",
            f"population_yearly_{ds_nodash}",
            mode="raw",
        )
        return None
    else:
        return yearly_pop


population()

if __name__ == "__main__":
    population().test()
