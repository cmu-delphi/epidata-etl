"""A DAG to queue Asset Events for sleepcycle files in the S3 bucket.

Replays snapshots already archived in S3 (it never re-pulls BigQuery). Each
snapshot holds the full source table, so a replay can reach any time_value:
the first entry is ingested in full (time_window_days=-1) to bootstrap history,
and widening `time_window_days` on the rest re-emits more than a normal run --
the mechanism behind a DP re-noise of old data.
"""

import logging
from datetime import datetime

from airflow.sdk import Metadata, Param, dag, task

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_sleepcycle.utils.constants as CONST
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
        # apply_backfill_order_flags stamps this per entry (forcing -1 on the
        # first), and it rides to the pipeline in the asset event extra.
        "time_window_days": Param(
            default=CONST.TIME_WINDOW_DAYS,
            type="integer",
            description=(
                "Days of history each replayed snapshot contributes, counting back from its "
                "report date. -1 processes a snapshot in full; the first entry of the backfill "
                "always gets -1 so the bootstrap ingests all of history."
            ),
        )
    }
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
def sleepcycle_backfill_dag():
    @task
    def get_files_list(**context):
        logger = logging.getLogger("sleepcycle_backfill_dag.get_files_list")
        logger.info("Starting to get files list for backfill.")

        s3_files = get_s3_all_files_metadata(GLOBAL_CONST.AWS_CONN_ID, GLOBAL_CONST.AWS_S3_BUCKET, CONST.PIPELINE_ID)
        result = select_backfill_files(
            s3_files,
            context["params"]["start_date"],
            context["params"]["end_date"],
            CONST.IGNORED_FILES,
            latest_per_date=context["params"]["latest_file_per_date"],
        )
        # date_key is what enables per-entry time windowing: the first snapshot
        # replayed gets time_window_days=-1 (full history), the rest the param.
        apply_backfill_order_flags(result, context, date_key="source_date")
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
            sources=["main"],  # Must match the pipeline's version_table_name.
            queue_key=merged_file["filename"],
        )
        yield Metadata(CONST.ASSET, merged_file)

    # Emits in map_index (list) order, so the list must be sorted; see docs/BACKFILL_ORDERING.md.
    create_asset_events.expand(file_dict=get_files_list())


sleepcycle_backfill_dag()
