"""Backfill DAG: replay historical va_respiratory raw files from S3 as Asset Events.

Unlike the ingestion DAG (`va_respiratory_asset`), this does NOT scrape the VA portal
(which only serves the last few days). It enumerates the raw cases/vaccines files already
archived in S3, emits one Asset Event per file in upload order (throttled through
`versioning.run_queue`), and lets the standard `va_respiratory` pipeline consume them.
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
from dags.delphi_va_respiratory.utils.helper_functions import (
    already_versioned_report_timestamps,
    build_recap_events,
    bundle_files_by_time,
    upload_ts_from_s3_key,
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
                "Append one recap event per data type covering ALL ingested dates (earliest to latest in "
                "S3), stamped at the current time so the versioning queue runs it last. Its is_latest fast "
                "path reopens any key an out-of-order backfill (or an earlier live run) left closed, healing "
                "main_latest. On by default; re-derives the whole archive per recap -- see build_recap_events."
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
def va_respiratory_backfill_asset():
    @task
    def get_files_list(**context):
        """Enumerate the S3 raw files to replay, within the requested window."""
        logger = logging.getLogger("va_respiratory_backfill_asset.get_files_list")
        # Both raw data types (cases, vaccines) feed the same asset/pipeline.
        s3_files = []
        for metadata in CONST.RAW_FILE_TYPE_MAPPING:
            s3_files.extend(
                get_s3_all_files_metadata(
                    GLOBAL_CONST.AWS_CONN_ID,
                    GLOBAL_CONST.AWS_S3_BUCKET,
                    CONST.PIPELINE_ID,
                    metadata_prefix=metadata,
                    file_suffix=".csv.gz",
                )
            )

        # Files within the requested window; latest_file_per_date keeps one per (reference date, data type).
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
        logger = logging.getLogger("va_respiratory_backfill_asset.dedup_files")
        groups: dict[tuple[str, str], list[dict]] = {}
        for f in sorted(files, key=lambda f: f["delphi_ts"]):
            groups.setdefault((f["source_date"], f["metadata"]), []).append(f)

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
                    for k in kept_in_group[-CONST.N_DEDUP_FILES :]
                ):
                    kept_in_group.append(f)
            kept.extend(kept_in_group)

        # Bundle files uploaded within BUNDLE_WINDOW_SECONDS (distinct reference dates) into one
        # issue
        kept = bundle_files_by_time(kept, CONST.BUNDLE_WINDOW_SECONDS)

        # Drop bundles whose report_ts_nominal is already committed
        report_ts = {b["filename"]: upload_ts_from_s3_key(b["filename"]) for b in kept}
        already_versioned = already_versioned_report_timestamps(
            GLOBAL_CONST.PG_CONN_ID, CONST.PIPELINE_ID, "main", list(report_ts.values())
        )
        if already_versioned:
            skipped = [name for name, ts in report_ts.items() if ts in already_versioned]
            logger.info("Skipping %d already-versioned issues: %s", len(skipped), skipped)
        kept = [b for b in kept if report_ts[b["filename"]] not in already_versioned]

        kept.sort(key=lambda f: upload_ts_from_s3_key(f["filename"]))
        # Append one recap per data type stamped
        if context["params"].get("full_season_recap"):
            all_files = [
                f.__dict__
                for metadata in CONST.RAW_FILE_TYPE_MAPPING
                for f in get_s3_all_files_metadata(
                    GLOBAL_CONST.AWS_CONN_ID,
                    GLOBAL_CONST.AWS_S3_BUCKET,
                    CONST.PIPELINE_ID,
                    metadata_prefix=metadata,
                    file_suffix=".csv.gz",
                )
            ]
            recap_ts = pendulum.now("UTC").format(GLOBAL_CONST.TIMESTAMP_FORMAT)
            kept = kept + build_recap_events(all_files, recap_ts)
        # Default grouping (single group): cases and vaccines both land in the one
        # `main` versioned table, so metadata/index finalization fires once on the
        # overall last event rather than per data type.
        apply_backfill_order_flags(kept, context)
        logger.info("Dedup cleanup: %d of %d candidates are distinct content", len(kept), len(files))
        return kept

    @task(
        outlets=[CONST.ASSET],
        map_index_template="{{ file_dict['filename'] }}",
        max_active_tis_per_dag=1,
    )
    def create_asset_events(file_dict, **context):
        """Emit one throttled asset event per issue (consumed by the va_respiratory pipeline)."""
        file_dict["init_versioning_with_indices"] = False
        merged_file = ensure_dag_params(file_dict, DAG_PARAMS, context)
        throttle_asset_event(
            context,
            dag_id=CONST.PIPELINE_ID,
            # Single versioning queue; must match the version_table_name used by
            # make_versioning_tasks in va_respiratory_pipeline ("main").
            sources=["main"],
            queue_key=merged_file["filename"],
        )
        import time

        time.sleep(2)
        yield Metadata(asset=CONST.ASSET, extra=merged_file)

    create_asset_events.expand(file_dict=dedup_files(get_files_list()))


va_respiratory_backfill_asset()

if __name__ == "__main__":
    va_respiratory_backfill_asset().test()
