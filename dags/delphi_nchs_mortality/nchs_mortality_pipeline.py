"DAG to process NCHS mortality files from any source into the postgres tables."

import re
from datetime import datetime
from pathlib import Path

from airflow.sdk import dag, task

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_nchs_mortality.utils.constants as CONST
from dags.common.pipeline.operators.s3_postgres_operator import S3ToPostgresOperator
from dags.common.pipeline.task_groups.versioning import make_versioning_tasks
from dags.common.pipeline.utils.crosswalk import resolve_crosswalk_table_task
from dags.common.pipeline.utils.helper_functions import (
    drop_temp_tables_by_pattern,
    get_asset_metadata,
    make_create_schema_task,
    print_asset_metadata,
    resolve_config_bundle,
    run_sql,
)
from dags.delphi_nchs_mortality.utils.nchs_mortality_tasks import build_long_table, normalize_nchs_mortality_table


@dag(
    dag_id=CONST.PIPELINE_ID,
    schedule=CONST.ASSET,
    start_date=datetime(2020, 2, 1),
    catchup=False,
    tags=[
        GLOBAL_CONST.TAG_REAL_INDICATOR,
        GLOBAL_CONST.TAG_ASSET_CONSUMER,
        CONST.PIPELINE_ID,
    ],
    template_searchpath=[
        f"{GLOBAL_CONST.BASE_SQL_PATH}/nchs_mortality/",
        f"{GLOBAL_CONST.BASE_SQL_PATH}/common",
    ],
    # Same reasoning as NHSN: keep a slot always open for the next asset
    # event, see helper_functions.get_asset_metadata's note on issue #56750.
    max_active_runs=1000,
)
def nchs_mortality():
    @task(inlets=[CONST.ASSET], multiple_outputs=True)
    def resolve_pipeline_config(**context):
        """Extract all metadata from the asset event and compute derived table names."""
        triggering_asset_events = context["triggering_asset_events"]
        print_asset_metadata(triggering_asset_events, CONST.ASSET)
        asset_metadata = get_asset_metadata(triggering_asset_events, CONST.ASSET)

        table_prefix = asset_metadata.get("metadata", None)
        if table_prefix is None:
            raise ValueError(
                "Expected 'metadata' field in asset metadata to determine table prefix, but it wasn't present. Check upstream asset events."
            )

        source_date = asset_metadata.get("source_date", None)
        if source_date is None:
            raise ValueError(
                "Expected 'source_date' field in asset metadata, but it wasn't present. Check upstream asset events."
            )
        file_ts = re.search(r"(\d{8}T\d{6})", asset_metadata["filename"]).group(1).lower()

        versioning_config = resolve_config_bundle(
            GLOBAL_CONST.VERSIONING_CONFIG, triggering_asset_events, CONST.ASSET, context
        )
        return {
            **{k: v for k, v in asset_metadata.items() if k not in versioning_config},
            "file_ts": file_ts,
            "table_prefix": table_prefix,
            "load_table_name": f"{table_prefix}_{file_ts}",
            "normalized_table_name": f"{table_prefix}_normalized_{file_ts}",
            "long_table_name": f"{table_prefix}_{CONST.LONG_TABLE_NAME}_{file_ts}",
            "temp_table_pattern": f"{table_prefix}%{file_ts}",
            "versioning_config": versioning_config,
        }

    config = resolve_pipeline_config()

    create_schemas = make_create_schema_task(CONST.PIPELINE_ID)

    create_long_table = run_sql.override(task_id="create_long_table")(
        sql=Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/common/create_and_overwrite_tables.sql"),
        params={
            "source": CONST.PIPELINE_ID,
            "table_name": config["long_table_name"],
            "columns": CONST.LONG_TABLE_COLUMN_TYPES,
            "overwrite": True,
            "primary_keys": CONST.LONG_TABLE_PRIMARY_KEYS,
        },
        postgres_conn_id=GLOBAL_CONST.PG_CONN_ID,
    )

    pull_nchs_mortality_from_s3 = S3ToPostgresOperator(
        task_id="pull_nchs_mortality_from_s3",
        aws_conn_id=GLOBAL_CONST.AWS_CONN_ID,
        postgres_conn_id=GLOBAL_CONST.PG_CONN_ID,
        s3_bucket=GLOBAL_CONST.AWS_S3_BUCKET,
        s3_key=config["filename"],
        postgres_table_name=f"{CONST.PIPELINE_ID}.{config['load_table_name']}",
        schema_types=None,
        mode="drop-create",
        trigger_rule="none_failed_min_one_success",
    )

    crosswalk_table_name = resolve_crosswalk_table_task(version_id=CONST.CROSSWALK_VERSION)
    normalize_task = normalize_nchs_mortality_table(
        config["load_table_name"], config["normalized_table_name"], crosswalk_table_name
    )
    build_long_task = build_long_table(config["normalized_table_name"], config["long_table_name"], crosswalk_table_name)

    versioning_tasks = make_versioning_tasks(
        GLOBAL_CONST.PG_CONN_ID,
        CONST.PIPELINE_ID,
        schema=CONST.VERSIONING_SCHEMA,
        source_table_name=config["long_table_name"],
        report_ts_nominal=config["source_date"],
        raw_file_name=config["filename"],
        versioning_config=config["versioning_config"],
        version_table_name="main",  # We use a single versioning table.
    )

    cleanup = drop_temp_tables_by_pattern(
        CONST.PIPELINE_ID, GLOBAL_CONST.PG_CONN_ID, config["drop_temp_tables"], config["temp_table_pattern"]
    )

    # No geomapping and no AcquisitionOperator here (unlike NHSN): the data is
    # already state/nation resolution, and this pipeline doesn't feed legacy
    # Acquisition.
    config >> create_schemas
    create_schemas >> create_long_table >> build_long_task
    create_schemas >> pull_nchs_mortality_from_s3 >> normalize_task >> build_long_task
    build_long_task >> versioning_tasks["before"]
    versioning_tasks["after"] >> cleanup


nchs_mortality()

if __name__ == "__main__":
    nchs_mortality().test()
