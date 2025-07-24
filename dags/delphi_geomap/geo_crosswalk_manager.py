"""Geocrosswalk Manager DAG.

This DAG has the following goals:
- Keep up to date with the latest crosswalk files (either by checking S3 daily or
  on a manual trigger).
- Store the crosswalk data in a latest table and a versioned table.
- Provide an interface to easily get the versioned crosswalk data in other DAGs.
- Provide an identifier for crosswalk version, so we can reproduce our pipelines
  made with older crosswalks and work with data sources that use older geocodes.

We assume that each crosswalk file appearing in S3 will have been pulled from an
outside source manually by someone familiar with GIS data and then processed
(validated, normalized, etc.) before uploading to S3. For the current crosswalk
files, the preprocessing was done with scripts/consolidate_geomapper.py and
scripts/convert_geocorr_parquet.py. In practice, these files should only be
updated about once every few years. The resulting files should be found in `tests/data/full/geomap`. To make them available to this DAG, run `just load-minio-test-data`.

The data processed is lightweight: each crosswalk file is ~84k rows and ~12MB as
a CSV file.

TODO:
- Error handling: rollback table changes if the load fails.
- Current schema is a placeholder. Need to game it out. Make sure we're robust
  to schema changes.
- Add logging (changes to registry, row changes, missing geo codes, etc.).
"""

import re
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow.decorators import dag, task, task_group
from airflow.operators.latest_only import LatestOnlyOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

from common.notifiers.slack_notifier import SlackNotifier
from common.operators.s3_postgres_operator import S3ToPostgresOperator
from common.utils.constants import DEFAULT_PARAMS
from common.utils.helper_functions import get_dag_params
from delphi_geomap.constants import GeoCrosswalkConstants

DAG_CONSTANTS = GeoCrosswalkConstants()
# Priority order for params:
# 1. Airflow Variables (if exists)
# 2. DAG-specific modifications to DEFAULT_PARAMS
# 3. DEFAULT_PARAMS
DEFAULT_PARAMS |= {"db_schema_name": "geomap", "s3_prefix": "geomap"}
params = get_dag_params("delphi_geomap", DEFAULT_PARAMS)


@dag(
    dag_id=DAG_CONSTANTS.DAG_ID,
    schedule=params["schedule"],
    start_date=datetime.strptime(params["start_date"], "%Y-%m-%d"),
    catchup=params["catchup"],
    tags=["geo", "crosswalk", "data-management"],
    dagrun_timeout=timedelta(minutes=120),
    on_success_callback=SlackNotifier("on_success_callback"),
    on_failure_callback=SlackNotifier("on_failure_callback"),
    template_searchpath=[
        f"{DAG_CONSTANTS.BASE_SQL_PATH}/geo_crosswalk_manager",
        f"{DAG_CONSTANTS.BASE_SQL_PATH}/common",
    ],
)
def geo_crosswalk_dag():
    # This DAG doesn't need to backfill. TODO: Double check this.
    # https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/dags.html#latest-only
    latest_only = LatestOnlyOperator(task_id="latest_only")

    # Initialize the database.
    db_init = SQLExecuteQueryOperator(
        task_id="db_init",
        sql="geo_crosswalk_manager_init.sql",
        params={"schema_name": params["db_schema_name"]},
        conn_id=params["db_conn_id"],
    )

    # TODO: Add a task to check for new columns in the crosswalk_data table.
    # If there are new columns, run the migration script.
    # check_for_new_columns = SQLExecuteQueryOperator(
    #     task_id="check_for_new_columns",
    #     sql="geo_crosswalk_manager_check_for_new_columns.sql",
    #     params={"schema_name": params["db_schema_name"]},
    # )

    # Get the new crosswalk files.
    s3_paths_to_process = get_new_crosswalk_files_task(
        s3_bucket=params["s3_bucket"],
        s3_prefix=params["s3_prefix"],
        db_schema_name=params["db_schema_name"],
        db_conn_id=params["db_conn_id"],
        aws_conn_id=params["aws_conn_id"],
    )

    process_files = process_file_task_group.partial(
        s3_bucket=params["s3_bucket"],
        aws_conn_id=params["aws_conn_id"],
        db_schema_name=params["db_schema_name"],
        db_conn_id=params["db_conn_id"],
    ).expand(s3_path=s3_paths_to_process)
    (latest_only >> db_init >> s3_paths_to_process >> process_files)


## Tasks
@task_group
def process_file_task_group(s3_path: str, s3_bucket: str, aws_conn_id: str, db_schema_name: str, db_conn_id: str):
    # Load the crosswalk files into the database.
    load_crosswalk_files = S3ToPostgresOperator(
        task_id="load_crosswalk_files",
        s3_key=s3_path,
        s3_bucket=s3_bucket,
        aws_conn_id=aws_conn_id,
        postgres_table_name=f"{db_schema_name}.crosswalk_raw",
        postgres_conn_id=db_conn_id,
        schema_types=DAG_CONSTANTS.RAW_LOAD_SCHEMA_DB,
        mode="truncate",
    )

    # Get the version ids and source file etags.
    version_id = get_version_id_task(s3_path=s3_path)
    source_file_etag = get_source_file_etag_task(s3_path=s3_path, s3_bucket=s3_bucket, aws_conn_id=aws_conn_id)

    # Insert the data into the crosswalk_data table.
    insert_data_into_crosswalk_data = insert_data_into_crosswalk_tables_task(
        version_id=version_id,
        source_file=s3_path,
        source_file_etag=source_file_etag,
        db_schema_name=db_schema_name,
        db_conn_id=db_conn_id,
    )

    (load_crosswalk_files >> version_id >> source_file_etag >> insert_data_into_crosswalk_data)


@task
def get_new_crosswalk_files_task(
    s3_bucket: str, s3_prefix: str, db_schema_name: str, db_conn_id: str, aws_conn_id: str
) -> list[str]:
    """Get list of new crosswalk files in S3.

    Currently just compares names, but can do ETags or LastModified timestamps
    if needed.
    """
    pg_hook = PostgresHook(postgres_conn_id=db_conn_id)
    s3_hook = S3Hook(aws_conn_id=aws_conn_id)

    s3_paths_to_process = s3_hook.list_keys(bucket_name=s3_bucket, prefix=s3_prefix)
    print(f"S3 paths to process: {s3_paths_to_process}")
    # Filter to only */geomapper_crosswalk_YYYYMMDD.parquet files
    crosswalk_pattern = re.compile(r".*/geomapper_crosswalk_\d{8}\.parquet$")
    s3_paths_to_process = [x for x in s3_paths_to_process if crosswalk_pattern.match(x)]
    print(f"Filtered S3 paths to process: {s3_paths_to_process}")
    registry_crosswalks = list(pg_hook.get_records(f"SELECT source_file FROM {db_schema_name}.crosswalk_versions;"))
    print(f"Registry crosswalks: {registry_crosswalks}")
    registry_crosswalks = [x[0] for x in registry_crosswalks]
    s3_paths_to_process = [x for x in s3_paths_to_process if x not in registry_crosswalks]
    print(f"Found {len(s3_paths_to_process)} new crosswalk files to process.")
    print(f"S3 paths to process: {s3_paths_to_process}")
    return s3_paths_to_process


@task
def get_version_id_task(s3_path: str) -> str:
    """Get the version ID for a given file path.

    The file path is expected to be in the format
    "geo_crosswalk_YYYYMMDDvN.parquet" where YYYYMMDD is the date of the
    crosswalk and N is the version number. Extract the YYYYMMDDvN.
    """
    try:
        return Path(s3_path).stem.split("_")[2]
    except Exception as e:
        raise ValueError(f"Failed to get version ID for {s3_path}. Should be in the format YYYYMMDDvN.") from e


@task
def get_source_file_etag_task(s3_path: str, s3_bucket: str, aws_conn_id: str) -> str:
    """Get the etag for a given file path."""
    s3_hook = S3Hook(aws_conn_id=aws_conn_id)
    return s3_hook.get_key(s3_path, s3_bucket).get()["ETag"].strip('"')


@task
def insert_data_into_crosswalk_tables_task(
    version_id: str, source_file: str, source_file_etag: str, db_schema_name: str, db_conn_id: str
):
    """Insert data into the crosswalk_data table."""
    pg_hook = PostgresHook(postgres_conn_id=db_conn_id)
    conn = pg_hook.get_conn()
    # From YYYYMMDDvN, get the YYYYMMDD part.
    date = version_id.split("v")[0]
    timestamp = datetime.strptime(date, "%Y%m%d").replace(tzinfo=timezone.utc)
    try:
        with conn.cursor() as cur:
            # 1. Create a new version row.
            cur.execute(
                f"""
                INSERT INTO {db_schema_name}.crosswalk_versions
                    (version_id, source_file, source_file_etag, created_timestamp)
                VALUES ('{version_id}', '{source_file}', '{source_file_etag}', '{timestamp}');
                """
            )

            # 2. Copy raw → versioned table.
            cur.execute(
                f"""
                INSERT INTO {db_schema_name}.crosswalk_data
                    (version_id, county, zip, state_abbr, state_name, state_num, cbsa,
                        cbsa_type, hrr, hsa, hhs, county_name, zip_name,
                        cbsa_name, hsa_name, hrr_name, population)
                SELECT {version_id}, county, zip, state_abbr, state_name, state_num, cbsa,
                        cbsa_type, hrr, hsa, hhs, county_name, zip_name,
                        cbsa_name, hsa_name, hrr_name, population
                FROM {db_schema_name}.crosswalk_raw;
                """
            )

            # 3. Refresh the materialised view.
            cur.execute(f"REFRESH MATERIALIZED VIEW {db_schema_name}.crosswalk_latest;")
        conn.commit()  # all good – atomically commit
    except Exception as e:
        conn.rollback()  # *anything* fails → roll back
        raise ValueError(
            f"""
            Crosswalk manager failed to insert data for version {version_id}.
            The two most common failure reasons are:
            1. The version ID already exists in the database. This name is
            based on the file name, so make sure to bump the version number
            if you're adding a new version for the same date. Otherwise,
            you might need to manually delete the existing version.
            2. The crosswalk data is invalid and it violates the unique
            constraints. Check the crosswalk data in S3 and make sure it's
            valid.
            """
        ) from e
    finally:
        conn.close()


geo_crosswalk_dag()


if __name__ == "__main__":
    geo_crosswalk_dag().test()
