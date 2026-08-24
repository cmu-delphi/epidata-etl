"""Backfill asset DAG for flusurv.

Unlike nrevss/nhsn's backfill DAGs -- which replay historical files already
archived in S3, one asset event per archived snapshot -- FluSurv-NET has no
such archive to replay: CDC's GRASP API only exposes its *current*
best-known values for every epiweek, not a sequence of past snapshots. So
"backfill" here means a single, one-time full-history pull in one asset
event, tagged with today's date as the nominal report timestamp (the only
"issue" date the live API can tell us), rather than `.expand()`-ing over many
historical files.

`start_date`/`end_date` (both required, see `BACKFILL_DAG_RUN_PARAMS`) bound
which epiweeks are kept, e.g. "2003-01-01"/today for the full history, or a
narrower window if you don't want to seed the whole archive. Run this once to
seed a fresh flusurv install (or to re-seed after dropping its tables); the
regular `flusurv_asset_ingestion` DAG then keeps the recent-history window
fresh going forward.
"""

from datetime import date, datetime

import pendulum
from airflow.sdk import Metadata, dag, task

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_flusurv.utils.constants as CONST
from dags.common.asset.hooks.grasp_hook import GraspHook
from dags.common.asset.utils.data_loading import load_dict_iterator_to_s3_csv_gz
from dags.common.asset.utils.helper_functions import (
    S3FileMetadata,
    apply_backfill_order_flags,
    ensure_dag_params,
    make_asset_result,
    throttle_asset_event,
)
from dags.delphi_flusurv.utils.grasp_client import fetch_flat_rows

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
    @task(outlets=[CONST.ASSET])
    def create_asset_event(**context):
        start_date = pendulum.from_format(context["params"]["start_date"], "YYYY-MM-DD", tz="UTC").date()
        end_date = pendulum.from_format(context["params"]["end_date"], "YYYY-MM-DD", tz="UTC").date()

        result = make_asset_result(CONST.PIPELINE_ID, CONST.GRASP_PREFIX)
        filename = result["filename"]

        # GRASP has no "give me this date range" call -- we always fetch every
        # season (see FULL_HISTORY_MAX_AGE_WEEKS) and filter client-side.
        all_rows = fetch_flat_rows(GraspHook(), max_age_weeks=CONST.FULL_HISTORY_MAX_AGE_WEEKS)
        rows = (row for row in all_rows if start_date <= date.fromisoformat(row["time_value"]) <= end_date)
        load_dict_iterator_to_s3_csv_gz(GLOBAL_CONST.AWS_CONN_ID, rows, key=filename, bucket=GLOBAL_CONST.AWS_S3_BUCKET)

        file_dict = S3FileMetadata.from_s3_filename(filename).__dict__
        # A single-event backfill: skip building indices until this (only and
        # final) event, matching nrevss/nhsn's backfill convention.
        file_dict["init_versioning_with_indices"] = False
        merged_file = ensure_dag_params(file_dict, DAG_PARAMS, context)
        apply_backfill_order_flags([merged_file], context)
        throttle_asset_event(
            context,
            dag_id=CONST.PIPELINE_ID,
            sources=["main"],
            queue_key=merged_file["filename"],
            report_ts_nominal=pendulum.from_format(merged_file["source_date"], "YYYYMMDD"),
        )
        yield Metadata(asset=CONST.ASSET, extra=merged_file)

    create_asset_event()


flusurv_backfill_asset()

if __name__ == "__main__":
    flusurv_backfill_asset().test()
