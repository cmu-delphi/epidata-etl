"""A DAG to queue Asset Events for NCHS mortality files in the S3 bucket."""

import logging
from datetime import datetime

from airflow.sdk import Metadata, dag, task

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_nchs_mortality.utils.constants as CONST
from dags.common.asset.utils.helper_functions import (
    apply_backfill_order_flags,
    ensure_dag_params,
    get_s3_all_files_metadata,
    select_backfill_files,
    throttle_asset_event,
)

DAG_PARAMS = (
    GLOBAL_CONST.VERSIONING_DAG_RUN_PARAMS | GLOBAL_CONST.DAG_CONTROL_PARAMS | GLOBAL_CONST.BACKFILL_DAG_RUN_PARAMS
)


@dag(
    dag_id=f"{CONST.PIPELINE_ID}_backfill_asset",
    schedule=None,
    start_date=datetime(2024, 4, 17),
    catchup=False,
    tags=[
        GLOBAL_CONST.TAG_REAL_INDICATOR,
        CONST.PIPELINE_ID,
        GLOBAL_CONST.TAG_BACKFILL,
        GLOBAL_CONST.TAG_ASSET_GENERATOR,
    ],
    params=DAG_PARAMS,
)
def nchs_mortality_backfill_dag():
    @task
    def get_files_list(**context):
        logger = logging.getLogger("nchs_mortality_backfill_dag.get_files_list")
        logger.info("Starting to get files list for backfill.")

        # Get all files metadata from S3 for this pipeline
        s3_files = get_s3_all_files_metadata(GLOBAL_CONST.AWS_CONN_ID, GLOBAL_CONST.AWS_S3_BUCKET, CONST.PIPELINE_ID)
        result = select_backfill_files(
            s3_files,
            context["params"]["start_date"],
            context["params"]["end_date"],
            CONST.IGNORED_FILES,
            latest_per_date=context["params"]["latest_file_per_date"],
        )
        apply_backfill_order_flags(result, context)
        return result

    @task(
        outlets=[CONST.ASSET],
        map_index_template="{{ file_dict['filename'] }}",
        max_active_tis_per_dag=1,
    )
    def create_asset_events(file_dict, **context):
        file_dict["init_versioning_with_indices"] = False
        # Files with metadata prefix "nchs_from_v4" came from the v4 epidata DB
        # via fetch-split and already have the long-table schema.
        file_dict["from_v4"] = file_dict.get("metadata") == "nchs_from_v4"
        merged_file = ensure_dag_params(file_dict, DAG_PARAMS, context)
        throttle_asset_event(
            context,
            dag_id=CONST.PIPELINE_ID,
            sources=["main"],  # Only one dataset/queue for NCHS mortality.
            queue_key=merged_file["filename"],
        )
        yield Metadata(CONST.ASSET, extra=merged_file)

    # Emits in map_index (list) order, so the list must be sorted; see docs/BACKFILL_ORDERING.md.
    create_asset_events.expand(file_dict=get_files_list())


nchs_mortality_backfill_dag()
