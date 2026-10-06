"""A DAG to queue Asset Events for NWSS files in the S3 bucket."""

import logging
from datetime import datetime

from airflow.sdk import Metadata, Param, dag, task

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_nwss.utils.constants as CONST
from dags.common.asset.utils.helper_functions import (
    apply_backfill_order_flags,
    ensure_dag_params,
    get_s3_all_files_metadata,
    select_backfill_files,
    throttle_asset_event,
)

DAG_PARAMS = (
    GLOBAL_CONST.VERSIONING_DAG_RUN_PARAMS
    | GLOBAL_CONST.DAG_CONTROL_PARAMS
    | GLOBAL_CONST.BACKFILL_DAG_RUN_PARAMS
    | {
        "dataset_id": Param(
            "all",
            type="string",
            enum=list(CONST.DATASET_MAPPING.keys()) + ["all"],
            description="Which dataset to download from? Only one will be triggered. For manual runs only.",
        ),
    }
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
def nwss_backfill_dag():
    @task
    def get_files_list(**context):
        logger = logging.getLogger("nwss_backfill_dag.get_files_list")
        logger.info("Starting to get files list for backfill.")

        metadata_prefix = context["params"].get("dataset_id")
        s3_files = list()
        if metadata_prefix == "all":
            for disease in CONST.DATASET_MAPPING.keys():
                sublist = get_s3_all_files_metadata(
                    GLOBAL_CONST.AWS_CONN_ID,
                    GLOBAL_CONST.AWS_S3_BUCKET,
                    CONST.PIPELINE_ID,
                    metadata_prefix=disease,
                    file_suffix=".csv.gz",
                )
                s3_files.extend(sublist)
        else:
            # "flu*" also matches flu_h5_*; delphi_ts starts with "2", so "flu_2"
            # matches only flu files.
            if metadata_prefix == "flu":
                metadata_prefix = "flu_2"
            s3_files = get_s3_all_files_metadata(
                GLOBAL_CONST.AWS_CONN_ID,
                GLOBAL_CONST.AWS_S3_BUCKET,
                CONST.PIPELINE_ID,
                metadata_prefix=metadata_prefix,
                file_suffix=".csv.gz",
            )

        # latest_file_per_date keeps one file per (source_date, pathogen).
        result = select_backfill_files(
            s3_files,
            context["params"]["start_date"],
            context["params"]["end_date"],
            CONST.IGNORED_FILES,
            per_metadata=True,
            latest_per_date=context["params"]["latest_file_per_date"],
        )
        apply_backfill_order_flags(result, context, source_key="metadata")
        return result

    @task(
        outlets=[CONST.ASSET],
        map_index_template="{{ file_dict['filename'] }}",
        max_active_tis_per_dag=1,
    )
    def create_asset_events(file_dict, **context):
        file_dict["init_versioning_with_indices"] = False
        merged_file = ensure_dag_params(file_dict, DAG_PARAMS, context)
        throttle_asset_event(
            context,
            dag_id=CONST.PIPELINE_ID,
            # One queue per versioned table; must match the version_table_name
            # of every versioning group in nwss_pipeline.
            sources=["main", "aux_data"],
            queue_key=merged_file["filename"],
        )
        yield Metadata(asset=CONST.ASSET, extra=merged_file)

    # Emits in map_index (list) order, so the list must be sorted; see docs/BACKFILL_ORDERING.md.
    create_asset_events.expand(file_dict=get_files_list())


nwss_backfill_dag()
