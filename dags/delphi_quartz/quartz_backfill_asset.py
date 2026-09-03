"""Backfill asset DAG for the Quartz Instrument antigen tests (covid + flu).

Enumerates every drop already sitting in one assay's stash bucket prefix
within a date range (e.g. historical drops that predate when live ingestion
started), copies each into our own managed lake, and emits one asset event
per drop -- the same "one event per historical snapshot" shape as nrevss/
nhsn's backfills, just enumerating stash drops instead of already-archived
lake files. See INDICATOR_ANALYSIS_SUMMARY.md.

One dag_id per assay (`make_quartz_backfill_asset`, looped over
`CONST.SOURCES` below), matching `quartz_asset.py`.

`start_date`/`end_date` (both required, see `BACKFILL_DAG_RUN_PARAMS`) bound
which stash drops get replayed.
"""

from datetime import datetime

import pendulum
from airflow.sdk import Metadata, dag, task

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_quartz.utils.constants as CONST
from dags.common.asset.utils.data_loading import load_from_s3_to_s3
from dags.common.asset.utils.helper_functions import (
    S3FileMetadata,
    apply_backfill_order_flags,
    ensure_dag_params,
    throttle_asset_event,
)
from dags.delphi_quartz.utils.quartz_stash_client import build_lake_filename, get_stash_csv_key, list_stash_drops

DAG_PARAMS = (
    GLOBAL_CONST.VERSIONING_DAG_RUN_PARAMS | GLOBAL_CONST.DAG_CONTROL_PARAMS | GLOBAL_CONST.BACKFILL_DAG_RUN_PARAMS
)


def make_quartz_backfill_asset(source: CONST.QuartzSource):
    """Build one assay's backfill DAG. Called once per `CONST.SOURCES` entry, below."""

    @dag(
        dag_id=f"{CONST.PIPELINE_ID}_{source.key}_backfill_asset",
        schedule=None,
        start_date=datetime(2025, 4, 1),
        catchup=False,
        tags=[
            GLOBAL_CONST.TAG_REAL_INDICATOR,
            GLOBAL_CONST.TAG_UNDER_CONSTRUCTION,
            f"{CONST.PIPELINE_ID}_{source.key}",
            GLOBAL_CONST.TAG_BACKFILL,
            GLOBAL_CONST.TAG_ASSET_GENERATOR,
        ],
        params=DAG_PARAMS,
    )
    def quartz_backfill_asset():
        @task
        def get_drops_in_range(**context):
            start_date = pendulum.from_format(context["params"]["start_date"], "YYYY-MM-DD", tz="UTC")
            end_date = pendulum.from_format(context["params"]["end_date"], "YYYY-MM-DD", tz="UTC")

            stash_bucket = CONST.get_stash_bucket()
            drops = list_stash_drops(CONST.STASH_AWS_CONN_ID, stash_bucket, source.stash_prefix)
            drops = [d for d in drops if d not in CONST.IGNORED_FILES]

            result = []
            for drop_folder in drops:
                filename = build_lake_filename(drop_folder, lake_prefix=source.lake_prefix)
                source_date = pendulum.from_format(filename.split("/")[1], "YYYYMMDD", tz="UTC")
                if not (start_date <= source_date <= end_date):
                    continue
                source_key = get_stash_csv_key(CONST.STASH_AWS_CONN_ID, stash_bucket, drop_folder, source.stash_prefix)
                load_from_s3_to_s3(
                    source_aws_conn_id=CONST.STASH_AWS_CONN_ID,
                    dest_aws_conn_id=GLOBAL_CONST.AWS_CONN_ID,
                    source_bucket=stash_bucket,
                    source_key=source_key,
                    dest_bucket=GLOBAL_CONST.AWS_S3_BUCKET,
                    dest_key=filename,
                    gzip_content=True,
                )
                result.append(S3FileMetadata.from_s3_filename(filename).__dict__)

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
                sources=["main"],
                queue_key=merged_file["filename"],
                report_ts_nominal=pendulum.from_format(merged_file["source_date"], "YYYYMMDD"),
            )
            yield Metadata(asset=CONST.ASSET, extra=merged_file)

        # Due to luck, the Assets will be generated in the order of the input list,
        # but Airflow doesn't guarantee this (see nrevss_backfill_asset.py's identical caveat).
        # Order matters a lot here specifically: the smoothed signal reads back
        # trailing history from the versioned table, so drops must land in
        # chronological order for the 7-day pooling to mean anything.
        create_asset_events.expand(file_dict=get_drops_in_range())

    return quartz_backfill_asset()


for _source in CONST.SOURCES:
    make_quartz_backfill_asset(_source)
