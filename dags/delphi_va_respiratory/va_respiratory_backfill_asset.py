"""Backfill DAGs for the va_respiratory sources, cases and vaccinations.

Unlike the ingestion DAGs, this does NOT scrape the VA portal (which only serves the last few
days). It enumerates one source's raw files already archived in S3, emits one Asset Event per
issue in upload order (throttled through `versioning.run_queue`), and lets that source's
pipeline consume them.
"""

import logging
from datetime import datetime

import pendulum
from airflow.sdk import Metadata, Param, dag, task

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_va_respiratory.utils.constants as CONST
from dags.common.asset.utils.helper_functions import (
    apply_backfill_order_flags,
    check_if_s3_file_matches_hash,
    ensure_dag_params,
    get_s3_all_files_metadata,
    get_s3_etag,
    select_backfill_files,
    throttle_asset_event,
)
from dags.common.core.queue_ts import nominal_ts_from_key, queue_ts_from_key
from dags.delphi_va_respiratory.utils.helper_functions import (
    already_versioned_report_timestamps,
    bundle_files_by_time,
    recap_event,
)

DAG_PARAMS = (
    GLOBAL_CONST.VERSIONING_DAG_RUN_PARAMS
    | GLOBAL_CONST.DAG_CONTROL_PARAMS
    | GLOBAL_CONST.BACKFILL_DAG_RUN_PARAMS
    | {
        "full_season_recap": Param(
            True,
            type="boolean",
            description=(
                "Append one recap event covering ALL ingested dates (earliest to latest in S3), "
                "stamped at the current time so the versioning queue runs it last. Its is_latest fast "
                "path reopens any key an out-of-order backfill (or an earlier live run) left closed, healing "
                "main_latest. On by default; re-derives the whole archive per recap -- see recap_event."
            ),
        )
    }
)


def make_backfill_dag(source: str):
    """Build one source's backfill DAG."""
    asset = CONST.ASSETS[source]
    s3_prefix = CONST.S3_PREFIXES[source]

    @dag(
        dag_id=f"{CONST.PIPELINE_ID}_{source}_backfill_asset",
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
    def va_backfill():
        @task
        def get_files_list(**context):
            """Enumerate the S3 raw files to replay, within the requested window."""
            logger = logging.getLogger(f"{s3_prefix}_backfill_asset.get_files_list")
            s3_files = get_s3_all_files_metadata(
                GLOBAL_CONST.AWS_CONN_ID,
                GLOBAL_CONST.AWS_S3_BUCKET,
                s3_prefix,
                file_suffix=".csv.gz",
            )

            # start/end filter the key folder (the upload date), like every other pipeline, so the
            # window matches clip cutoffs. With latest_file_per_date, per_metadata keys the pick on
            # (upload date, reference date), collapsing same-day re-uploads of one reference date.
            result = select_backfill_files(
                s3_files,
                context["params"]["start_date"],
                context["params"]["end_date"],
                per_metadata=True,
                latest_per_date=context["params"]["latest_file_per_date"],
            )

            logger.info("Backfill candidates: %d files", len(result))
            return result

        @task
        def dedup_files(files: list[dict], **context) -> list[dict]:
            """Drop duplicate-content and already-versioned uploads before replay, then order and flag what's left."""
            logger = logging.getLogger(f"{s3_prefix}_backfill_asset.dedup_files")
            groups: dict[str, list[dict]] = {}
            for f in sorted(files, key=lambda f: f["delphi_ts"]):
                groups.setdefault(f["metadata"], []).append(f)  # by reference date

            kept = []
            for group in groups.values():
                kept_in_group = []
                for f in group:
                    if not any(
                        check_if_s3_file_matches_hash(
                            GLOBAL_CONST.AWS_CONN_ID,
                            GLOBAL_CONST.AWS_S3_BUCKET,
                            f["filename"],
                            get_s3_etag(GLOBAL_CONST.AWS_CONN_ID, GLOBAL_CONST.AWS_S3_BUCKET, k["filename"]),
                        )
                        # Same window as the live asset DAG, so a revert to older content still replays.
                        for k in kept_in_group[-CONST.N_DEDUP_FILES :]
                    ):
                        kept_in_group.append(f)
                kept.extend(kept_in_group)

            # Bundle files uploaded within BUNDLE_WINDOW_SECONDS (distinct reference dates) into one
            # issue
            kept = bundle_files_by_time(kept, CONST.BUNDLE_WINDOW_SECONDS)

            # Drop bundles whose report_ts_nominal is already committed
            report_ts = {b["filename"]: nominal_ts_from_key(b["filename"]) for b in kept}
            already_versioned = already_versioned_report_timestamps(
                GLOBAL_CONST.PG_CONN_ID, CONST.PIPELINE_ID, source, list(report_ts.values())
            )
            if already_versioned:
                skipped = [name for name, ts in report_ts.items() if ts in already_versioned]
                logger.info("Skipping %d already-versioned issues: %s", len(skipped), skipped)
            kept = [b for b in kept if report_ts[b["filename"]] not in already_versioned]

            kept.sort(key=lambda f: queue_ts_from_key(f["filename"]))
            # Append one recap covering the whole archive, stamped now
            if context["params"].get("full_season_recap"):
                all_files = [
                    f.__dict__
                    for f in get_s3_all_files_metadata(
                        GLOBAL_CONST.AWS_CONN_ID,
                        GLOBAL_CONST.AWS_S3_BUCKET,
                        s3_prefix,
                        file_suffix=".csv.gz",
                    )
                ]
                recap_ts = pendulum.now("UTC").format(GLOBAL_CONST.TIMESTAMP_FORMAT)
                if all_files:
                    kept.append(recap_event(all_files, recap_ts, s3_prefix))
            # Single group: metadata/index finalization fires once on the overall last event.
            apply_backfill_order_flags(kept, context)
            logger.info("Dedup cleanup: %d of %d candidates are distinct content", len(kept), len(files))
            return kept

        @task(
            outlets=[asset],
            map_index_template="{{ file_dict['filename'] }}",
            max_active_tis_per_dag=1,
        )
        def create_asset_events(file_dict, **context):
            """Emit one throttled asset event per issue (consumed by this source's pipeline)."""
            file_dict["init_versioning_with_indices"] = False
            merged_file = ensure_dag_params(file_dict, DAG_PARAMS, context)
            throttle_asset_event(
                context,
                dag_id=CONST.PIPELINE_ID,
                sources=[source],  # the pipeline's version_table_name
                queue_key=merged_file["filename"],
            )
            yield Metadata(asset=asset, extra=merged_file)

        create_asset_events.expand(file_dict=dedup_files(get_files_list()))

    return va_backfill()


for source in CONST.RAW_FILE_TYPES:
    make_backfill_dag(source)
