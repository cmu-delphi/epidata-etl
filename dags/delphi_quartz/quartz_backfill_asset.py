"""Backfill asset DAG for the Quartz antigen tests (covid + flu).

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

`start_date`/`end_date` (see `BACKFILL_DAG_RUN_PARAMS`) bound which stash
drops get replayed; the defaults cover every drop.

Ordering: each drop is triggered one at a time (`max_active_tis_per_dag=1`)
and waited on to completion before the next starts -- the smoothed signal
reads back trailing history from the versioned table, so drops must land
chronologically for the 7-day pooling to mean anything. That keeps
quartz_{key}_asset_ingestion in order, but the `quartz` pipeline DAG it
asset-triggers still fires asynchronously; see docs/BACKFILL_ORDERING.md for
what the run_queue does and does not guarantee past that point.

A replay of drops older than the newest versioned drop adds their records to
`quartz_raw_records`, but versioning bounds their rows at the next recorded
report time, so the open values do not change. Run `quartz_restate` for the
affected test dates after such a replay.
"""

from datetime import datetime

import structlog
from airflow.sdk import Metadata, Param, dag, task
from airflow.sdk.exceptions import AirflowSkipException

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_quartz.utils.constants as CONST
from dags.common.asset.utils.helper_functions import (
    S3FileMetadata,
    apply_backfill_order_flags,
    ensure_dag_params,
    throttle_asset_event,
)
from dags.delphi_quartz.utils.quartz_stash_client import (
    build_lake_filename,
    copy_drop_to_lake,
    drops_in_range,
    get_stash_csv_keys,
    list_stash_drops,
    stash_csv_has_records,
)

logger = structlog.get_logger("quartz_backfill_asset")

DAG_PARAMS = (
    GLOBAL_CONST.VERSIONING_DAG_RUN_PARAMS
    | GLOBAL_CONST.DAG_CONTROL_PARAMS
    | GLOBAL_CONST.BACKFILL_DAG_RUN_PARAMS
    | {
        # One run at a time: each run aggregates from the shared
        # quartz_raw_records table before versioning, so a concurrent later
        # drop would leak its records into an earlier run's version.
        GLOBAL_CONST.MAX_CONCURRENT_PIPELINE_RUNS_KEY: Param(
            default=1,
            type="integer",
            description="Max downstream pipeline runs allowed in-flight before the next asset event is emitted. "
            "Keep at 1 for Quartz; see the comment in quartz_backfill_asset.py.",
        ),
    }
)


def make_quartz_backfill_asset(source: CONST.QuartzSource):
    """Build one assay's backfill DAG. Called once per `CONST.SOURCES` entry, below."""

    @dag(
        dag_id=f"{CONST.PIPELINE_ID}_{source.key}_backfill_asset",
        schedule=None,
        default_args=CONST.DEFAULT_ARGS,
        start_date=datetime(2025, 4, 1),
        catchup=False,
        tags=[
            GLOBAL_CONST.TAG_DATA_PIPELINE,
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
            sorts), as the S3FileMetadata dict of its future lake file.

            No copy here: one task that copies thousands of drops runs out
            of memory. create_asset_events copies each drop in its own task.
            """
            stash_bucket = CONST.get_stash_bucket()
            stash_prefix = CONST.get_stash_prefix(source.key)
            drops = list_stash_drops(CONST.STASH_AWS_CONN_ID, stash_bucket, stash_prefix)
            drops = [d for d in drops if d not in CONST.IGNORED_FILES]
            in_range = drops_in_range(drops, context["params"]["start_date"], context["params"]["end_date"])

            # The last entry carries the finalize flags, so it must not be a
            # header-only drop that create_asset_events skips.
            while in_range and not any(
                stash_csv_has_records(CONST.STASH_AWS_CONN_ID, stash_bucket, key)
                for key in get_stash_csv_keys(CONST.STASH_AWS_CONN_ID, stash_bucket, in_range[-1], stash_prefix)
            ):
                logger.warning("Dropping trailing header-only stash drop", drop_folder=in_range.pop())

            result = [
                S3FileMetadata.from_s3_filename(
                    build_lake_filename(drop_folder, lake_prefix=source.lake_prefix)
                ).__dict__
                for drop_folder in in_range
            ]

            # Sets finalize_versioning_with_indices: False on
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
            drop_folder = S3FileMetadata.from_s3_filename(file_dict["filename"]).delphi_ts.format("YYYY_MM_DD_HH_mm")
            _dest_key, has_records = copy_drop_to_lake(
                CONST.STASH_AWS_CONN_ID,
                CONST.get_stash_bucket(),
                drop_folder,
                CONST.get_stash_prefix(source.key),
                source.lake_prefix,
                GLOBAL_CONST.AWS_CONN_ID,
                GLOBAL_CONST.AWS_S3_BUCKET,
            )
            # Copied to the lake above regardless; just never emitted.
            if not has_records:
                raise AirflowSkipException(
                    f"{drop_folder} carries no test records (header-only drop); nothing to emit."
                )

            merged_file = ensure_dag_params(file_dict, DAG_PARAMS, context)
            throttle_asset_event(
                context,
                dag_id=CONST.PIPELINE_ID,
                sources=["main"],
                queue_key=merged_file["filename"],
            )
            yield Metadata(asset=CONST.ASSET, extra=merged_file)

        create_asset_events.expand(file_dict=get_drops_in_range())

    return quartz_backfill_asset()


for _source in CONST.SOURCES:
    make_quartz_backfill_asset(_source)
