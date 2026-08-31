"DAG to process NCHS mortality files from any source into the postgres tables."

import re
from datetime import datetime
from pathlib import Path

from airflow.sdk import Param, dag, task
from airflow.task.trigger_rule import TriggerRule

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

_EXTRA_PARAMS = {
    "pre_processed": Param(
        default=False,
        type="boolean",
        description=(
            "When True, the S3 file already has the long-table schema "
            "(signal, geo_type, geo_value, fill_method, time_value, value) and is "
            "loaded directly into the long table, bypassing normalize and build_long. "
            "Set automatically via asset metadata for files produced by fetch-split (nchs_preproc_ prefix)."
        ),
    ),
}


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
    params=_EXTRA_PARAMS,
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
        # Asset metadata takes priority; fall back to DAG param for manual triggers.
        pre_processed = asset_metadata.get("pre_processed", context["params"].get("pre_processed", False))
        return {
            **{k: v for k, v in asset_metadata.items() if k not in versioning_config},
            "file_ts": file_ts,
            "table_prefix": table_prefix,
            "load_table_name": f"{table_prefix}_{file_ts}",
            "normalized_table_name": f"{table_prefix}_normalized_{file_ts}",
            "long_table_name": f"{table_prefix}_{CONST.LONG_TABLE_NAME}_{file_ts}",
            "temp_table_pattern": f"{table_prefix}%{file_ts}",
            "versioning_config": versioning_config,
            "pre_processed": pre_processed,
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

    @task.branch
    def branch_on_processing_mode(pre_processed: bool) -> str:
        return "load_preproc_from_s3" if pre_processed else "pull_nchs_mortality_from_s3"

    branch = branch_on_processing_mode(config["pre_processed"])

    pull_nchs_mortality_from_s3 = S3ToPostgresOperator(
        task_id="pull_nchs_mortality_from_s3",
        aws_conn_id=GLOBAL_CONST.AWS_CONN_ID,
        postgres_conn_id=GLOBAL_CONST.PG_CONN_ID,
        s3_bucket=GLOBAL_CONST.AWS_S3_BUCKET,
        s3_key=config["filename"],
        postgres_table_name=f"{CONST.PIPELINE_ID}.{config['load_table_name']}",
        schema_types=None,
        mode="drop-create",
    )

    # Pre-processed path: file already has long-table schema, load directly.
    load_preproc_from_s3 = S3ToPostgresOperator(
        task_id="load_preproc_from_s3",
        aws_conn_id=GLOBAL_CONST.AWS_CONN_ID,
        postgres_conn_id=GLOBAL_CONST.PG_CONN_ID,
        s3_bucket=GLOBAL_CONST.AWS_S3_BUCKET,
        s3_key=config["filename"],
        postgres_table_name=f"{CONST.PIPELINE_ID}.{config['long_table_name']}",
        schema_types=CONST.LONG_TABLE_COLUMN_TYPES,
        mode="append",
    )

    crosswalk_table_name = resolve_crosswalk_table_task(version_id=CONST.CROSSWALK_VERSION)
    normalize_task = normalize_nchs_mortality_table(
        config["load_table_name"], config["normalized_table_name"], crosswalk_table_name
    )
    build_long_task = build_long_table(config["normalized_table_name"], config["long_table_name"], crosswalk_table_name)

    @task(trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS)
    def long_table_ready():
        """Convergence point: long table is populated via either processing path."""

    converge = long_table_ready()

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
    create_schemas >> branch
    branch >> pull_nchs_mortality_from_s3 >> normalize_task >> build_long_task
    branch >> load_preproc_from_s3
    create_schemas >> create_long_table
    create_long_table >> build_long_task
    create_long_table >> load_preproc_from_s3
    [build_long_task, load_preproc_from_s3] >> converge
    converge >> versioning_tasks["before"]
    versioning_tasks["after"] >> cleanup


nchs_mortality()

if __name__ == "__main__":
    nchs_mortality().test()
