"""Backfill asset DAG for flusurv.

GRASP has no snapshot archive of its own -- it only exposes the current
best-known values for every epiweek -- so the archive this DAG replays is
seeded from the legacy epidata `flusurv` table instead:
`tools/legacy_data/flusurv_to_pseudo_raw.py` writes one gzipped CSV per
legacy issue and uploads it to S3 as `flusurv/{YYYYMMDD}/grasp_{YYYYMMDD}T000000.csv.gz`,
alongside whatever files the live `flusurv_asset_ingestion` DAG has archived
since. This DAG simply replays that archive in `source_date` order, one
asset event per file, the same way the nrevss/nhsn backfills do.

`start_date`/`end_date` (both required, see `BACKFILL_DAG_RUN_PARAMS`) bound
which files are replayed by `source_date`. A fresh full-history live pull, if
ever wanted, is a manual run of `flusurv_asset_ingestion` with its
`max_age_weeks` param set high, not this DAG.
"""

from datetime import datetime

import pendulum
from airflow.sdk import Metadata, dag, task

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_flusurv.utils.constants as CONST
from dags.common.asset.utils.helper_functions import (
    apply_backfill_order_flags,
    ensure_dag_params,
    get_s3_all_files_metadata,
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
        start_date = pendulum.from_format(context["params"]["start_date"], "YYYY-MM-DD")
        end_date = pendulum.from_format(context["params"]["end_date"], "YYYY-MM-DD")

        # Get all files metadata from S3 for this pipeline.
        s3_files = get_s3_all_files_metadata(GLOBAL_CONST.AWS_CONN_ID, GLOBAL_CONST.AWS_S3_BUCKET, CONST.PIPELINE_ID)

        # Filter down to just the files within the date range.
        s3_files = [
            s3_file
            for s3_file in s3_files
            if start_date <= pendulum.from_format(s3_file.source_date, "YYYYMMDD", tz="UTC") <= end_date
        ]

        # Filter out problematic files before any further processing.
        s3_files = [f for f in s3_files if f.filename not in CONST.IGNORED_FILES]

        # If all files are requested, just return.
        if context["params"]["load_all_files"]:
            result = [s3_file.__dict__ for s3_file in s3_files]
        else:
            # Else, group by source date and pick out the latest file for each date.
            latest_file_by_date = {}
            for s3_file in s3_files:
                source_date = s3_file.source_date
                if source_date not in latest_file_by_date:
                    latest_file_by_date[source_date] = s3_file
                else:
                    existing_file = latest_file_by_date[source_date]
                    if s3_file.delphi_ts > existing_file.delphi_ts:
                        latest_file_by_date[source_date] = s3_file
            result = [s3_file.__dict__ for s3_file in latest_file_by_date.values()]

        result.sort(key=lambda f: f["source_date"])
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
            report_ts_nominal=pendulum.from_format(file_dict["source_date"], "YYYYMMDD"),
        )
        yield Metadata(CONST.ASSET, extra=merged_file)

    create_asset_events.expand(file_dict=get_files_list())


flusurv_backfill_asset()

if __name__ == "__main__":
    flusurv_backfill_asset().test()
