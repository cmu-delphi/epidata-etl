"""Asset-ingestion DAGs for the vha_respiratory sources, cases and vaccinations.

Each scrapes one portal file type and archives changed files under its own prefix as
vha_respiratory_{source}/{upload date}/{reference date}_{stamp}.csv.gz: the folder is the upload (release)
date, like every other pipeline's keys.
"""

import hashlib

import pendulum
import requests
import structlog
from airflow.sdk import Label, Metadata, Param, dag, task
from airflow.sdk.bases.sensor import PokeReturnValue

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_vha_respiratory.utils.constants as CONST
from dags.common.asset.utils.helper_functions import (
    S3FileMetadata,
    apply_backfill_order_flags,
    check_if_s3_file_matches_hash,
    ensure_dag_params,
    get_s3_all_files_metadata,
    throttle_asset_event,
)
from dags.common.core import http_retry
from dags.delphi_vha_respiratory.utils.helper_functions import (
    bundle_event,
    get_va_content_hash,
    gzip_normalized,
    is_csv_response,
    scrape_csv_filename,
)

# queue_throttle_assets defaults False, which leaves scheduled runs with no ordering enforcement at
# all. VHA needs it.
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


def make_asset_dag(source: str):
    """Build one source's asset-ingestion DAG."""
    asset = CONST.ASSETS[source]
    raw_file_suffix = CONST.RAW_FILE_TYPES[source]
    s3_prefix = CONST.S3_PREFIXES[source]

    @dag(
        start_date=pendulum.datetime(2025, 4, 1),
        dag_id=f"{CONST.PIPELINE_ID}_{source}_asset_ingestion",
        tags=[
            GLOBAL_CONST.TAG_REAL_INDICATOR,
            CONST.PIPELINE_ID,
            GLOBAL_CONST.TAG_ASSET_GENERATOR,
        ],
        params=DAG_PARAMS,
        schedule=CONST.SCHEDULE,
        max_active_runs=1,
    )
    def vha_asset():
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
            """Returns done only when the most recent VHA file for this data type has changed.

            Checks one reference date, the latest filename scraped from the VHA page. Its hash is
            compared against the last N_DEDUP_FILES versions stored in S3 for that reference date,
            not only the latest one, so a source that flips between a few content variants does
            not look changed on every poll.
            """
            log = logger.bind(task="check_if_updated")
            log.info("Checking most recent date for dataset", source=source)

            try:
                matches = scrape_csv_filename(raw_file_suffix, log)
            except requests.RequestException as exc:
                if not http_retry.is_transient_http_error(exc):
                    raise
                log.warning("Transient VHA website error; rescheduling sensor", error=str(exc))
                return PokeReturnValue(is_done=False)
            # The VHA page lists its files newest-first, and scrape_csv_filename keeps page order.
            latest_filename = matches[0]
            file_date_str, _ = latest_filename.split("_", 1)
            ref_date = file_date_str.replace("-", "")

            # One reference date's uploads sit in any upload-date folder: {s3_prefix}/*/{ref_date}*
            recent = get_s3_all_files_metadata(
                GLOBAL_CONST.AWS_CONN_ID, GLOBAL_CONST.AWS_S3_BUCKET, s3_prefix, metadata_prefix=ref_date
            )[-CONST.N_DEDUP_FILES :]

            current_hash = get_va_content_hash(latest_filename, log)
            if current_hash is None:
                log.warning("Could not hash most recent VHA file (rescheduling)")
                return PokeReturnValue(is_done=False)

            if not any(
                check_if_s3_file_matches_hash(
                    GLOBAL_CONST.AWS_CONN_ID, GLOBAL_CONST.AWS_S3_BUCKET, f.filename, current_hash
                )
                for f in recent
            ):
                log.info("VHA file not among last files (downloading)", date=file_date_str)
                return PokeReturnValue(is_done=True)

            log.info("VHA file already among last files (rescheduling)", date=file_date_str)
            return PokeReturnValue(is_done=False)

        @task(
            trigger_rule="none_failed_min_one_success",
            retries=15,
            retry_delay=pendulum.duration(minutes=5),
            retry_exponential_backoff=True,
            max_retry_delay=pendulum.duration(hours=1),
        )
        def download_changed_files(**context) -> list[dict]:
            """Download all files that changed in the last CONST.LOOKBACK_DAYS days.

            VHA revises each reference date's file over time instead of only adding new dates, so
            this re-downloads the live file for every date in the lookback window and compares each
            one against the last N_DEDUP_FILES versions stored in S3 for that reference date.
            Only new content is uploaded under a new S3 key and returned for asset events.
            """
            log = logger.bind(task="download_changed_files")
            from airflow.providers.amazon.aws.hooks.s3 import S3Hook

            s3_hook = S3Hook(aws_conn_id=GLOBAL_CONST.AWS_CONN_ID)
            today = pendulum.today("UTC")
            cutoff = today.subtract(days=CONST.LOOKBACK_DAYS)
            changed_files: list[dict] = []

            log.info("Scanning last days for changes", lookback_days=CONST.LOOKBACK_DAYS)

            s3_all = get_s3_all_files_metadata(GLOBAL_CONST.AWS_CONN_ID, GLOBAL_CONST.AWS_S3_BUCKET, s3_prefix)
            recent_by_date: dict[str, list[S3FileMetadata]] = {}
            for f in s3_all:
                if pendulum.from_format(f.metadata, "YYYYMMDD") < cutoff:
                    continue
                recent_by_date.setdefault(f.metadata, []).append(f)
            # s3_all is sorted ascending by delphi_ts, so the tail is the most recent N.
            for date_key in recent_by_date:
                recent_by_date[date_key] = recent_by_date[date_key][-CONST.N_DEDUP_FILES :]

            # One upload timestamp per run, so these files share a report_ts_nominal and folder.
            timestamp_str = pendulum.now("UTC").format(GLOBAL_CONST.TIMESTAMP_FORMAT)

            current = cutoff
            while current <= today:
                ref_date_key = current.format("YYYYMMDD")
                ref_date_str = current.format("YYYY-MM-DD")
                va_filename = f"{ref_date_str}_{raw_file_suffix}.csv"

                with http_retry.fail_fast_unless_transient(f"Failed to download {va_filename}"):
                    try:
                        response = http_retry.request("GET", CONST.DOWNLOAD_URL.format(filename=va_filename))
                    except requests.HTTPError as exc:
                        if getattr(exc.response, "status_code", None) == 404:
                            current = current.add(days=1)
                            continue
                        raise

                if not is_csv_response(response):
                    current = current.add(days=1)
                    continue

                gzipped_data = gzip_normalized(response.content)
                current_hash = hashlib.md5(gzipped_data).hexdigest()

                if any(
                    check_if_s3_file_matches_hash(
                        GLOBAL_CONST.AWS_CONN_ID, GLOBAL_CONST.AWS_S3_BUCKET, f.filename, current_hash
                    )
                    for f in recent_by_date.get(ref_date_key, [])
                ):
                    log.info("Content already among last files (skipping)", date=ref_date_str)
                    current = current.add(days=1)
                    continue

                s3_key = f"{s3_prefix}/{timestamp_str[:8]}/{ref_date_key}_{timestamp_str}.csv.gz"
                s3_hook.load_bytes(gzipped_data, key=s3_key, bucket_name=GLOBAL_CONST.AWS_S3_BUCKET, replace=False)
                log.info("Uploaded changed file to S3", s3_key=s3_key)
                changed_files.append(S3FileMetadata.from_s3_filename(s3_key).__dict__)

                current = current.add(days=1)

            return changed_files

        @task(trigger_rule="none_failed_min_one_success")
        def prepare_files(files: list[dict], **context) -> list[dict]:
            """Filter, order, and flag changed files before per-issue asset emission."""
            # The asset downloads a whole batch in one pass, so its files are one issue.
            batch = [f for f in files if f]
            valid_files = [bundle_event(batch)] if batch else []
            apply_backfill_order_flags(valid_files, context)
            for file_dict in valid_files:
                file_dict["init_versioning_with_indices"] = False
            return valid_files

        @task(
            outlets=[asset],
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
                sources=[source],  # the pipeline's version_table_name
                queue_key=merged_file["filename"],
            )
            yield Metadata(asset=asset, extra=merged_file)

        branch = branch_on_run_type()
        sensor = check_if_updated()
        files = download_changed_files()

        branch >> Label("scheduled") >> sensor >> files
        branch >> Label("manual") >> files
        emit_asset_events.expand(file_dict=prepare_files(files))

    return vha_asset()


for source in CONST.RAW_FILE_TYPES:
    make_asset_dag(source)
