"Manage the datalake assets for va respiratory."

import gzip
import hashlib
from datetime import timedelta

import pendulum
import requests
import structlog
from airflow.providers.http.hooks.http import HttpHook
from airflow.sdk import Label, Metadata, Param, dag, task
from airflow.sdk.bases.sensor import PokeReturnValue

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_va_respiratory.utils.constants as CONST
from dags.common.asset.utils.helper_functions import (
    S3FileMetadata,
    apply_backfill_order_flags,
    check_if_s3_file_matches_hash,
    ensure_dag_params,
    get_s3_all_files_metadata,
    http_hook_run_with_retry,
    throttle_asset_event,
)
from dags.delphi_va_respiratory.utils.helper_functions import (
    get_va_content_hash,
    merge_files_by_type,
    scrape_csv_filename,
    upload_ts_from_s3_key,
)

# queue_throttle_assets defaults False, which leaves scheduled runs with no ordering enforcement at
# all. VA needs it.
DAG_PARAMS = (
    GLOBAL_CONST.VERSIONING_DAG_RUN_PARAMS
    | GLOBAL_CONST.DAG_CONTROL_PARAMS
    | {
        GLOBAL_CONST.QUEUE_THROTTLE_ASSETS_PARAM_KEY: Param(
            True,
            type="boolean",
            description=(
                "Enqueue each asset event and wait for capacity, so the downstream versioning ingests in upload order."
            ),
        )
    }
)


@dag(
    start_date=pendulum.datetime(2025, 4, 1),
    dag_id=f"{CONST.PIPELINE_ID}_asset_ingestion",
    tags=[
        GLOBAL_CONST.TAG_REAL_INDICATOR,
        CONST.PIPELINE_ID,
        GLOBAL_CONST.TAG_ASSET_GENERATOR,
    ],
    params=DAG_PARAMS,
    schedule=CONST.SCHEDULE,
    max_active_runs=1,
)
def va_respiratory_asset():
    logger = structlog.get_logger("airflow.task")

    @task.branch
    def branch_on_run_type(**context):
        if "manual" in context["run_id"]:
            return "download_changed_files"
        elif "scheduled" in context["run_id"]:
            return "check_if_updated"
        else:
            return "download_changed_files"

    @task.sensor(
        poke_interval=CONST.POKE_INTERVAL_IN_MIN * 60,
        timeout=CONST.TIMEOUT_IN_DAYS * 24 * 60 * 60,
        mode="reschedule",
    )
    def check_if_updated(**context):
        """Returns done only when the most recent VA file for any data type has changed.

        Checks a single reference date per dataset type (VA's latest scraped filename), and
        compares its hash against the last N_DEDUP_FILES versions already stored in S3 for that
        date — not just the single latest one — so that upstream sources which alternate/revert
        between a small number of content variants don't look "changed" on every poll.
        """
        log = logger.bind(task="check_if_updated")
        log.info("Starting update check. Looking at most recent file per dataset type")

        for metadata, raw_file_suffix in CONST.RAW_FILE_TYPE_MAPPING.items():
            log.info("Checking most recent date for dataset", metadata=metadata)

            try:
                matches = scrape_csv_filename(raw_file_suffix, log)
            except requests.exceptions.RequestException as exc:
                log.warning("Transient VA website error; rescheduling sensor", error=str(exc))
                return PokeReturnValue(is_done=False)
            # scrape_csv_filename returns filenames sorted newest-first; take the first
            latest_filename = matches[0]
            file_date_str, _ = latest_filename.split("_", 1)

            # Get the last N files for the same reference day
            recent = get_s3_all_files_metadata(
                GLOBAL_CONST.AWS_CONN_ID,
                GLOBAL_CONST.AWS_S3_BUCKET,
                CONST.PIPELINE_ID,
                date_to_check=file_date_str.replace("-", ""),
                metadata_prefix=metadata,
            )[-CONST.N_DEDUP_FILES :]

            current_hash = get_va_content_hash(latest_filename, log)
            if current_hash is None:
                log.warning("Could not hash most recent VA file (skipping)", metadata=metadata)
                continue

            # Compare against the last files
            if not any(
                check_if_s3_file_matches_hash(
                    GLOBAL_CONST.AWS_CONN_ID, GLOBAL_CONST.AWS_S3_BUCKET, f.filename, current_hash
                )
                for f in recent
            ):
                log.info("VA file not among last files (downloading)", metadata=metadata, date=file_date_str)
                return PokeReturnValue(is_done=True)

            log.info("VA file already among last files", metadata=metadata, date=file_date_str)

        log.info("No updates found (rescheduling)", datasets=list(CONST.RAW_FILE_TYPE_MAPPING.keys()))
        return PokeReturnValue(is_done=False)

    @task(
        trigger_rule="none_failed_min_one_success",
        retries=15,
        retry_delay=timedelta(minutes=5),
        retry_exponential_backoff=True,
        max_retry_delay=timedelta(hours=1),
    )
    def download_changed_files(**context) -> list[dict]:
        """Download all files that changed in the last CONST.LOOKBACK_DAYS days across all data types.

        VA republishes/revises each reference date's file over time rather than only adding new
        dates, so this re-downloads the live VA file for every date in the lookback window (not
        just S3 upload history) and compares each against the last N_DEDUP_FILES versions already
        stored in S3 for that date, per dataset type. Only genuinely new content gets uploaded (as
        a new S3 key) and returned for downstream asset events.
        """
        log = logger.bind(task="download_changed_files")
        from airflow.providers.amazon.aws.hooks.s3 import S3Hook

        s3_hook = S3Hook(aws_conn_id=GLOBAL_CONST.AWS_CONN_ID)
        today = pendulum.today("UTC")
        cutoff = today.subtract(days=CONST.LOOKBACK_DAYS)
        changed_files: list[dict] = []

        for metadata, raw_file_suffix in CONST.RAW_FILE_TYPE_MAPPING.items():
            log.info("Scanning last days for changes", lookback_days=CONST.LOOKBACK_DAYS, metadata=metadata)

            # Collect the latest S3 files per source_date for quick lookup
            s3_all = get_s3_all_files_metadata(
                GLOBAL_CONST.AWS_CONN_ID, GLOBAL_CONST.AWS_S3_BUCKET, CONST.PIPELINE_ID, metadata_prefix=metadata
            )
            recent_by_date: dict[str, list[S3FileMetadata]] = {}
            for f in s3_all:
                if pendulum.from_format(f.source_date, "YYYYMMDD") < cutoff:
                    continue
                recent_by_date.setdefault(f.source_date, []).append(f)
            # s3_all is sorted ascending by delphi_ts, so the tail is the most recent N.
            for date_key in recent_by_date:
                recent_by_date[date_key] = recent_by_date[date_key][-CONST.N_DEDUP_FILES :]

            # One upload timestamp for every file of this data type ingested this run, so they
            # share one report_ts_nominal .
            timestamp_str = pendulum.now("UTC").format(GLOBAL_CONST.TIMESTAMP_FORMAT)

            # Walk each day in the lookback window
            current = cutoff
            while current <= today:
                source_date_key = current.format("YYYYMMDD")
                ref_date_str = current.format("YYYY-MM-DD")
                va_filename = f"{ref_date_str}_{raw_file_suffix}.csv"

                # Download from VA website (retries on 5xx/429/timeouts)
                try:
                    response = http_hook_run_with_retry(
                        HttpHook(http_conn_id=CONST.HTTP_CONN_ID),
                        f"/DataFileDownloads?container=seasonal-review&filePath={va_filename}",
                        headers={"User-Agent": GLOBAL_CONST.USER_AGENT},
                    )
                except requests.exceptions.HTTPError as exc:
                    if exc.response is not None and exc.response.status_code == 404:
                        current = current.add(days=1)
                        continue
                    raise

                content_type = response.headers.get("Content-Type", "")
                if "csv" not in content_type and "octet-stream" not in content_type:
                    current = current.add(days=1)
                    continue

                gzipped_data = bytearray(gzip.compress(response.content, mtime=0))
                gzipped_data[9] = 255
                current_hash = hashlib.md5(gzipped_data).hexdigest()

                # Skip if the content is already present in the last files of the same reference day.
                if any(
                    check_if_s3_file_matches_hash(
                        GLOBAL_CONST.AWS_CONN_ID, GLOBAL_CONST.AWS_S3_BUCKET, f.filename, current_hash
                    )
                    for f in recent_by_date.get(source_date_key, [])
                ):
                    log.info("Content already among last files (skipping)", metadata=metadata, date=ref_date_str)
                    current = current.add(days=1)
                    continue

                # Upload to S3
                s3_key = f"{CONST.PIPELINE_ID}/{source_date_key}/{metadata}_{timestamp_str}.csv.gz"
                s3_hook.load_bytes(gzipped_data, key=s3_key, bucket_name=GLOBAL_CONST.AWS_S3_BUCKET, replace=False)
                log.info("Uploaded changed file to S3", s3_key=s3_key)
                changed_files.append(S3FileMetadata.from_s3_filename(s3_key).__dict__)

                current = current.add(days=1)

        return changed_files

    @task(trigger_rule="none_failed_min_one_success")
    def prepare_files(files: list[dict], **context) -> list[dict]:
        """Filter, order, and flag changed files before per-issue asset emission."""
        valid_files = merge_files_by_type([f for f in files if f])
        valid_files.sort(key=lambda f: upload_ts_from_s3_key(f["filename"]))
        apply_backfill_order_flags(valid_files, context)
        for file_dict in valid_files:
            file_dict["init_versioning_with_indices"] = False
        return valid_files

    @task(
        outlets=[CONST.ASSET],
        map_index_template="{{ file_dict['filename'] }}",
        max_active_tis_per_dag=1,
        trigger_rule="none_failed_min_one_success",
    )
    def emit_asset_events(file_dict, **context):
        """Emit one asset event per issue"""
        merged_file = ensure_dag_params(file_dict, DAG_PARAMS, context)
        throttle_asset_event(
            context,
            dag_id=CONST.PIPELINE_ID,
            sources=["main"],
            queue_key=merged_file["filename"],
            report_ts_nominal=upload_ts_from_s3_key(merged_file["filename"]),
        )
        yield Metadata(asset=CONST.ASSET, extra=merged_file)

    branch = branch_on_run_type()
    sensor = check_if_updated()
    files = download_changed_files()

    branch >> Label("scheduled") >> sensor >> files
    branch >> Label("manual") >> files
    emit_asset_events.expand(file_dict=prepare_files(files))


va_respiratory_asset()

if __name__ == "__main__":
    va_respiratory_asset().test()
