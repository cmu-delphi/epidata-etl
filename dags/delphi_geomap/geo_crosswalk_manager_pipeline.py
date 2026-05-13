"""Geocrosswalk Manager DAG.

This DAG's main goal is to load crosswalk data into the database.

Notes on running the DAG:
- All runs should be triggered manually.
- On initial run, the DAG will load all crosswalk files from an S3 bucket into
  the database and backdate them to the date in the file name. This initial run
  requires the BACKDATE_CROSSWALK_VERSIONS = True in the DAG (see below).
- On subsequent runs the DAG will only load new crosswalk files.
- The crosswalk files are expected to be in the format
  "geo_crosswalk_YYYYMMDDvN.parquet" where YYYYMMDD is the date of the crosswalk
  and N is a version number.
- We strongly suggest that every indicator DAG pin the crosswalk version ID and
  migrate it mindfully and intentionally.
- The existing crosswalk files are assumed to be in `tests/data/full/geomap`.
  Ask a team member if you need the files. They can be loaded into Minio S3 with
  `just load-minio-test-data`.
- The schema of the crosswalk files is expected to match exactly. If the schema
  needs to be updated (likely if we add new geo codes, which will add new
  columns), a manual intervention will be required to adjust the tables. Likely
  a statistical developer will need to run a bunch of analysis beforehand.

Notes on crosswalk data:
- These crosswalk files will be updated once a year or so. A statistical developer
  will need to manually produce the new crosswalk file and place it into S3. Two
  scripts are provided in script/, that generated the initial crosswalk files. See
  the documentation in those scripts for more details.
- We assume that each crosswalk file appearing in S3 will have been pulled from an
  outside source manually by someone familiar with GIS data and then processed
  (validated, normalized, etc.) before uploading to S3.
- Each crosswalk file is ~84k rows, ~16 columns, and ~12MB as a CSV file.
"""

import os
import re
from datetime import datetime, timezone
from pathlib import Path

import pendulum
import structlog
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.standard.operators.latest_only import LatestOnlyOperator
from airflow.sdk import Param, dag, task, task_group

from dags.common.core.constants import BASE_SQL_PATH, TAG_UTILS
from dags.common.pipeline.operators.s3_postgres_operator import S3ToPostgresOperator
from dags.delphi_geomap.constants import GeoCrosswalkConstants

# connection ids
AWS_S3_BUCKET = os.getenv("AWS_S3_BUCKET", "localdev")
PG_CONN_ID = "postgres_default"
AWS_CONN_ID = "aws_default"

# unique-ish per dag (some may share constants)
DAG_ID = "geomap"
DAG_CONSTANTS = GeoCrosswalkConstants()
S3_KEY = DAG_ID
BACKDATE_CROSSWALK_VERSIONS = True


@dag(
    dag_id=DAG_ID,
    schedule=None,
    start_date=pendulum.DateTime(year=2020, month=2, day=1),
    catchup=False,
    tags=["geo", "crosswalk", "data-management", TAG_UTILS],
    template_searchpath=[
        f"{BASE_SQL_PATH}/geo_crosswalk_manager",
        f"{BASE_SQL_PATH}/common",
    ],
    # We want to process one crosswalk file at a time to avoid load table
    # contention and overwrites. So we use max_active_tasks=1. See:
    # https://airflow.apache.org/docs/apache-airflow/2.11.0/_api/airflow/models/dag/index.html#airflow.models.dag.DAG
    max_active_runs=1,
    params={
        "clear_existing_tables": Param(
            default=False,
            type="boolean",
            description="If the existing tables should be cleared before loading new data. Useful for fixing data issues without dealing with a migration.",
        )
    },
)
def geo_crosswalk_dag():
    #  TODO: Double check. This is here to make sure the DAG doesn't try to
    #  catch up.
    # https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/dags.html#latest-only
    latest_only = LatestOnlyOperator(task_id="latest_only")

    # Initialize the database.
    db_init = SQLExecuteQueryOperator(
        task_id="db_init",
        sql="geo_crosswalk_manager_init.sql",
        params={
            "schema_name": DAG_ID,
            # We need to filter out the population column because it's not a geo column.
            "geo_cols": {k: v for k, v in DAG_CONSTANTS.RAW_LOAD_SCHEMA_DB.items() if k != "population"},
        },
        conn_id=PG_CONN_ID,
    )

    # Get the new crosswalk files.
    s3_paths_to_process = get_new_crosswalk_files_task(
        s3_bucket=AWS_S3_BUCKET,
        s3_prefix=S3_KEY,
        db_schema_name=DAG_ID,
        db_conn_id=PG_CONN_ID,
        aws_conn_id=AWS_CONN_ID,
    )

    # Process each file.
    process_files = process_file_task_group.partial(
        s3_bucket=AWS_S3_BUCKET,
        aws_conn_id=AWS_CONN_ID,
        db_schema_name=DAG_ID,
        db_conn_id=PG_CONN_ID,
    ).expand(s3_path=s3_paths_to_process)

    (latest_only >> db_init >> s3_paths_to_process >> process_files)


## Tasks
@task_group
def process_file_task_group(
    s3_path: str,
    s3_bucket: str,
    aws_conn_id: str,
    db_schema_name: str,
    db_conn_id: str,
):
    # Get the version ids, get load table name, and validate.
    version_id = get_version_id_task(s3_path=s3_path)
    load_table_name = get_load_table_name(version_id, db_schema_name)
    valid_crosswalk = check_crosswalk_valid(load_table_name)

    # Load crosswalk files into a loading table in the database.
    load_crosswalk_file = S3ToPostgresOperator(
        task_id="load_crosswalk_file",
        aws_conn_id=aws_conn_id,
        postgres_conn_id=db_conn_id,
        s3_bucket=s3_bucket,
        s3_key=s3_path,
        postgres_table_name=load_table_name,
        schema_types=DAG_CONSTANTS.RAW_LOAD_SCHEMA_DB,
        mode="create",
    )
    source_file_etag = get_source_file_etag_task(
        s3_path=s3_path,
        s3_bucket=s3_bucket,
        aws_conn_id=aws_conn_id,
    )

    # Insert the data into the crosswalk_data table.
    insert_data_into_crosswalk_data = insert_data_into_crosswalk_tables_task(
        version_id=version_id,
        source_file=s3_path,
        source_file_etag=source_file_etag,
        db_schema_name=db_schema_name,
        db_conn_id=db_conn_id,
        load_table_name=load_table_name,
    )
    # this is technically redundant, just included to make the dependence above explicit
    (version_id >> load_table_name >> load_crosswalk_file >> insert_data_into_crosswalk_data)
    valid_crosswalk >> insert_data_into_crosswalk_data
    source_file_etag >> insert_data_into_crosswalk_data


@task
def get_new_crosswalk_files_task(
    s3_bucket: str,
    s3_prefix: str,
    db_schema_name: str,
    db_conn_id: str,
    aws_conn_id: str,
) -> list[str]:
    """Get list of new crosswalk files in S3.

    Currently just compares names, but can do ETags or LastModified timestamps
    if needed.
    """
    pg_hook = PostgresHook(postgres_conn_id=db_conn_id)
    s3_hook = S3Hook(aws_conn_id=aws_conn_id)
    logger = structlog.get_logger("get_new_crosswalk_files_task")
    s3_paths_to_process = s3_hook.list_keys(bucket_name=s3_bucket, prefix=s3_prefix)
    logger.info("S3 paths: ", s3_paths_to_process=s3_paths_to_process)
    # Filter to only */geomapper_crosswalk_YYYYMMDD.parquet files
    crosswalk_pattern = re.compile(r".*/geomapper_crosswalk_\d{8}\.parquet$")
    s3_paths_to_process = [x for x in s3_paths_to_process if crosswalk_pattern.match(x)]
    logger.info("S3 paths that match regex: ", s3_paths_to_process=s3_paths_to_process)
    registry_crosswalks = list(pg_hook.get_records(f"SELECT source_file FROM {db_schema_name}.crosswalk_versions;"))
    logger.info("Registry crosswalks: ", registry_crosswalks=registry_crosswalks)
    registry_crosswalks = [x[0] for x in registry_crosswalks]
    s3_paths_to_process = [x for x in s3_paths_to_process if x not in registry_crosswalks]
    logger.info("S3 paths that are not in registry: ", s3_paths_to_process=s3_paths_to_process)
    if not registry_crosswalks and not s3_paths_to_process:
        raise ValueError(
            "No crosswalk files found in S3 or registry. Please add crosswalk files to S3 before running the DAG."
        )
    return s3_paths_to_process


@task
def get_version_id_task(s3_path: str) -> str:
    """Get the version ID for a given file path.

    The file path is expected to be in the format
    "geo_crosswalk_YYYYMMDD.parquet" where YYYYMMDD is the date of the
    crosswalk. Extract the YYYYMMDD.
    """
    try:
        return Path(s3_path).stem.split("_")[2]
    except Exception as e:
        raise ValueError(f"Failed to get version ID for {s3_path}. Should be in the format YYYYMMDD.") from e


@task
def check_crosswalk_valid(load_table_name: str):
    # TODO: add checks:
    # 1. no geo_level has both a total value and contained values (e.g. Virgin Islands or other geos without Census tracts)
    # 2. check against stable known list of geos (e.g. the state files). Don't do this for levels which are known to vary a lot
    # 3. check that no region has negative values
    # 4. check that no region has too large of values
    # 5. check that no key is repeated
    pass


@task
def get_load_table_name(version_id: str, db_schema_name: str) -> str:
    """Create the name for the temporary load table for the data from version_id."""
    return f"{db_schema_name}.crosswalk_raw_{version_id}"


@task
def get_source_file_etag_task(s3_path: str, s3_bucket: str, aws_conn_id: str) -> str:
    """Get the etag for a given file path."""
    s3_hook = S3Hook(aws_conn_id=aws_conn_id)
    return s3_hook.get_key(s3_path, s3_bucket).get()["ETag"].strip('"')


@task
def insert_data_into_crosswalk_tables_task(
    version_id: str,
    source_file: str,
    source_file_etag: str,
    db_schema_name: str,
    db_conn_id: str,
    load_table_name: str,
    **context,
):
    """Insert data into the crosswalk_data table."""
    pg_hook = PostgresHook(postgres_conn_id=db_conn_id)
    conn = pg_hook.get_conn()
    if BACKDATE_CROSSWALK_VERSIONS:
        timestamp = datetime.strptime(version_id, "%Y%m%d").replace(tzinfo=timezone.utc)
    else:
        timestamp = datetime.strptime(context["ds_nodash"], "%Y%m%d")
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
            cols_str = ", ".join(DAG_CONSTANTS.RAW_LOAD_SCHEMA_DB.keys())
            cur.execute(
                f"""
                INSERT INTO {db_schema_name}.crosswalk_data
                    (version_id, {cols_str})
                SELECT {version_id}, {cols_str}
                FROM {load_table_name};
                """
            )

            # 3. Drop the load table.
            cur.execute(f"DROP TABLE {load_table_name};")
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
