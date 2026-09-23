"""Backfill asset DAG for the Quartz Instrument antigen tests (covid + flu).

Enumerates every drop already sitting in one assay's stash bucket prefix
within a date range (e.g. historical drops that predate when live ingestion
started), copies each into our own managed lake, and emits one asset event
per drop -- the same "copy to lake + emit the asset directly" shape nrevss/
nhsn's backfills use, just enumerating stash drops instead of already-archived
lake files. This does NOT drive `quartz_{key}_asset_ingestion` -- copying a
raw file to the lake is trivial, cheap to duplicate here exactly like nrevss's
backfill duplicates it, unlike the real per-drop computation (normalize,
fold into `quartz_raw_records`, aggregate) which lives entirely in
`quartz_pipeline.py` now and only ever runs once per emitted event, regardless
of whether that event came from live ingestion or this DAG. See
`quartz_pipeline.py`'s module docstring for why that computation moved there.

Because this DAG never touches `quartz_{key}_asset_ingestion`, that DAG can
be safely paused while this one runs -- the standard SOP every other
pipeline's backfill already relies on. Ordering across drops (the smoothed
signal reads back trailing history from the versioned table, so drops must
land chronologically for the 7-day pooling to mean anything) is handled the
same way nrevss/claims already handle it: `queue_throttle_assets` (on by
default for backfill DAGs, see `BACKFILL_DAG_RUN_PARAMS`) makes each emitted
event's downstream versioning step wait behind any earlier-nominal-date
event still in `run_queue`, via `wait_for_queue_ordering`.

One dag_id per assay (`make_quartz_backfill_asset`, looped over
`CONST.SOURCES` below), matching `quartz_asset.py`.

Ordering: each drop is triggered one at a time (`max_active_tis_per_dag=1`)
and waited on to completion before the next starts -- the smoothed signal
reads back trailing history from the versioned table, so drops must land
chronologically for the 7-day pooling to mean anything. That guarantees
quartz_{key}_asset_ingestion runs, and finishes, in order; the `quartz`
pipeline DAG it asset-triggers in turn still fires asynchronously, so this
carries forward the same "ordering by luck, not a hard guarantee past that
point" caveat the old single-hop design already had (see nrevss_backfill_asset.py's
identical note) -- just pushed one hop further downstream than before.
"""

from datetime import datetime

import pendulum
import structlog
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
from dags.delphi_quartz.utils.quartz_stash_client import (
    build_lake_filename,
    get_stash_csv_key,
    list_stash_drops,
    parse_drop_folder,
    stash_csv_has_records,
)

logger = structlog.get_logger("quartz_backfill_asset")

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
        def get_drops_in_range(**context) -> list[dict]:
            """Every drop_folder in this assay's stash bucket within
            [start_date, end_date], chronological (list_stash_drops already
            sorts), copied into the lake here and returned as each drop's
            own S3FileMetadata dict, ready to emit as an asset event.
            """
            start_date = pendulum.from_format(context["params"]["start_date"], "YYYY-MM-DD", tz="UTC")
            end_date = pendulum.from_format(context["params"]["end_date"], "YYYY-MM-DD", tz="UTC")

            stash_bucket = CONST.get_stash_bucket()
            drops = list_stash_drops(CONST.STASH_AWS_CONN_ID, stash_bucket, source.stash_prefix)
            drops = [d for d in drops if d not in CONST.IGNORED_FILES]
            in_range = [d for d in drops if start_date <= parse_drop_folder(d) <= end_date]

            result = []
            for drop_folder in in_range:
                source_key = get_stash_csv_key(CONST.STASH_AWS_CONN_ID, stash_bucket, drop_folder, source.stash_prefix)
                dest_key = build_lake_filename(drop_folder, lake_prefix=source.lake_prefix)
                load_from_s3_to_s3(
                    source_aws_conn_id=CONST.STASH_AWS_CONN_ID,
                    dest_aws_conn_id=GLOBAL_CONST.AWS_CONN_ID,
                    source_bucket=stash_bucket,
                    source_key=source_key,
                    dest_bucket=GLOBAL_CONST.AWS_S3_BUCKET,
                    dest_key=dest_key,
                    gzip_content=True,
                )
                # Copied to the lake above regardless; just never emitted.
                if not stash_csv_has_records(CONST.STASH_AWS_CONN_ID, stash_bucket, source_key):
                    logger.warning("Skipping header-only stash drop (no test records)", drop_folder=drop_folder)
                    continue

                result.append(S3FileMetadata.from_s3_filename(dest_key).__dict__)

            # Sets build_metadata_tables/finalize_versioning_with_indices: False on
            # every entry but the group's last, True on the last -- same ordering
            # flags every other backfill in this repo sets.
            apply_backfill_order_flags(result, context)
            for entry in result:
                entry["init_versioning_with_indices"] = False
            return result

        @task(
            outlets=[CONST.ASSET],
            map_index_template="{{ file_dict['filename'] }}",
            max_active_tis_per_dag=1,
        )
        def create_asset_events(file_dict, **context):
            merged_file = ensure_dag_params(file_dict, DAG_PARAMS, context)
            throttle_asset_event(
                context,
                dag_id=CONST.PIPELINE_ID,
                sources=["main"],
                queue_key=merged_file["filename"],
                report_ts_nominal=merged_file["delphi_ts"],
            )
            yield Metadata(asset=CONST.ASSET, extra=merged_file)

        create_asset_events.expand(file_dict=get_drops_in_range())

    return quartz_backfill_asset()


for _source in CONST.SOURCES:
    make_quartz_backfill_asset(_source)
