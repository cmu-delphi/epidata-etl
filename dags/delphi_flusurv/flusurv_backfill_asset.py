"""Backfill asset DAG for flusurv.

GRASP has no snapshot archive of its own -- it only exposes the current
best-known values for every epiweek -- so the archive this DAG replays is
seeded from the legacy epidata `flusurv` table instead:
`tools/legacy_data/flusurv_to_pseudo_raw.py` writes one gzipped CSV per
legacy issue and uploads it to S3 as `flusurv/{YYYYMMDD}/grasp_{YYYYMMDD}T000000.csv.gz`,
alongside whatever files the live `flusurv_asset_ingestion` DAG has archived
since. This DAG simply replays that archive in `source_date` order, one
asset event per file, the same way the nrevss/nhsn backfills do.
"""

from datetime import datetime

from airflow.sdk import Metadata, dag, task

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_flusurv.utils.constants as CONST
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
    start_date=datetime(2025, 4, 1),
    catchup=False,
    tags=[
        GLOBAL_CONST.TAG_REAL_INDICATOR,
        CONST.PIPELINE_ID,
        GLOBAL_CONST.TAG_BACKFILL,
        GLOBAL_CONST.TAG_ASSET_GENERATOR,
    ],
    params=DAG_PARAMS,
)
def flusurv_backfill_asset():
    @task
    def get_files_list(**context):
        # Get all files metadata from S3 for this pipeline.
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
        merged_file = ensure_dag_params(file_dict, DAG_PARAMS, context)
        throttle_asset_event(
            context,
            dag_id=CONST.PIPELINE_ID,
            sources=["main"],  # Only one dataset/queue for flusurv.
            queue_key=merged_file["filename"],
        )
        yield Metadata(CONST.ASSET, extra=merged_file)

    create_asset_events.expand(file_dict=get_files_list())


flusurv_backfill_asset()

if __name__ == "__main__":
    flusurv_backfill_asset().test()
