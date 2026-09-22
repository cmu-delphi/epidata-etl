"""Manage the datalake asset for the Quartz Instrument antigen tests (covid + flu).

Like claims data (delivered via a private SFTP server this repo only scans,
never fetches from actively -- see `claims_asset.py`), Quartz data arrives
through a private channel Delphi doesn't control the timing of, not an API
or dataset this DAG queries directly: a private feed (historically IMAP
email, now S3 per covidcast-indicators) is handled entirely outside Airflow,
and an external process deposits raw daily CSVs into a separate "stash"
bucket/connection (`quartz_default`) under `{stash_prefix}/{YYYY_MM_DD_HH_MM}/*.csv`
-- one prefix per assay (`quartz-sars` for covid, `quartz-flu` for flu; see
`constants.SOURCES`). All this DAG does is notice a new drop and re-home it
into our own managed lake (`load_from_s3_to_s3`) -- from that point on it's a
completely ordinary S3FileMetadata-tracked asset, ingested by
`quartz_pipeline.py` the same way as every other source: normalize, fold into
the persistent `quartz_raw_records` table, aggregate, geomap, compute
signals, version. See `quartz_pipeline.py`'s module docstring for why folding
into a persistent raw table (rather than treating each drop as a
self-contained delivery) matters for Quartz specifically -- a TestDate's true
count can arrive split across several drops (stragglers observed up to 90
days late), and no single drop is ever "the complete picture" for a date on
its own.

One dag_id per assay (`make_quartz_asset`, looped over `CONST.SOURCES` below)
so each can be paused/scheduled independently -- mirrors
`delphi_claims_data.claims_asset.make_claims_asset`. Both feed the same
shared `CONST.ASSET`, which the single `quartz` pipeline DAG consumes,
dispatching internally by which assay produced the triggering event (see
`quartz_pipeline.py`).

`quartz_{key}_backfill_asset` does NOT drive this DAG -- unlike an earlier
version of this split, it copies drops into the lake and emits asset events
directly, the same "copy to lake + emit the asset directly" shape nrevss/
nhsn's backfills use (see `quartz_backfill_asset.py`). That means this DAG
can be safely paused while its backfill counterpart runs, same SOP as every
other pipeline in this repo -- pausing only stops this DAG's own
schedule/sensor from picking up new live drops, and nothing about backfill
depends on this DAG being active.
"""

import re
from datetime import datetime

from airflow.sdk import Label, Metadata, dag, task
from airflow.sdk.bases.sensor import PokeReturnValue
from airflow.sdk.exceptions import AirflowFailException, AirflowSkipException

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_quartz.utils.constants as CONST
from dags.common.asset.utils.data_loading import load_from_s3_to_s3
from dags.common.asset.utils.helper_functions import (
    S3FileMetadata,
    ensure_dag_params,
    get_s3_latest_file_metadata,
    throttle_asset_event,
)
from dags.delphi_quartz.utils.quartz_stash_client import (
    build_lake_filename,
    find_next_stash_drop,
    get_stash_csv_key,
    stash_csv_has_records,
)

DAG_PARAMS = GLOBAL_CONST.VERSIONING_DAG_RUN_PARAMS | GLOBAL_CONST.DAG_CONTROL_PARAMS


def _resolve_drop_folder(context) -> str:
    return context["ti"].xcom_pull(task_ids="branch_on_run_type", key="drop_folder") or context["ti"].xcom_pull(
        task_ids="check_for_updates", key="drop_folder"
    )


def _resolve_filename(context) -> str:
    return context["ti"].xcom_pull(task_ids="pull_from_stash", key="filename") or context["ti"].xcom_pull(
        task_ids="branch_on_run_type", key="filename"
    )


def make_quartz_asset(source: CONST.QuartzSource):
    """Build one assay's asset-ingestion DAG. Called once per `CONST.SOURCES` entry, below."""

    @dag(
        start_date=datetime(2025, 4, 1),
        dag_id=f"{CONST.PIPELINE_ID}_{source.key}_asset_ingestion",
        render_template_as_native_obj=True,
        tags=[
            GLOBAL_CONST.TAG_REAL_INDICATOR,
            GLOBAL_CONST.TAG_UNDER_CONSTRUCTION,
            f"{CONST.PIPELINE_ID}_{source.key}",
            f"{CONST.PIPELINE_ID}_{source.key}_asset",
            GLOBAL_CONST.TAG_ASSET_GENERATOR,
        ],
        schedule=CONST.asset_schedule(source.key),
        max_active_runs=1,
        params=DAG_PARAMS,
    )
    def quartz_asset():
        @task.branch
        def branch_on_run_type(**context):
            if re.search("manual", context["run_id"]):
                drop = find_next_stash_drop(
                    CONST.STASH_AWS_CONN_ID,
                    CONST.get_stash_bucket(),
                    GLOBAL_CONST.AWS_CONN_ID,
                    GLOBAL_CONST.AWS_S3_BUCKET,
                    lake_prefix=source.lake_prefix,
                    stash_prefix=source.stash_prefix,
                )
                if context["params"].get("force_download_new") or drop:
                    if drop is None:
                        raise AirflowFailException(
                            "force_download_new was set, but no drops exist in the stash bucket."
                        )
                    context["ti"].xcom_push(key="drop_folder", value=drop)
                    return "pull_from_stash"

                latest_file = get_s3_latest_file_metadata(
                    GLOBAL_CONST.AWS_CONN_ID,
                    GLOBAL_CONST.AWS_S3_BUCKET,
                    CONST.PIPELINE_ID,
                    metadata_prefix=source.lake_prefix,
                )
                if latest_file is None:
                    raise AirflowFailException(
                        "No new stash drop, and nothing already copied into the lake to re-emit."
                    )
                # Nothing new; re-emit the latest already-copied file so
                # downstream consumers can still be (re)triggered manually.
                context["ti"].xcom_push(key="filename", value=latest_file.filename)
                return "add_asset_metadata"

            elif re.search("scheduled", context["run_id"]):
                return "check_for_updates"

            elif re.search("backfill", context["run_id"]):
                raise AirflowFailException(
                    f"Backfill should be run with {CONST.PIPELINE_ID}_{source.key}_backfill_asset"
                )

        @task.sensor(
            poke_interval=CONST.POKE_INTERVAL_IN_MIN * 60,
            timeout=CONST.TIMEOUT_IN_DAYS * 24 * 60 * 60,
            mode="reschedule",
        )
        def check_for_updates(**context):
            drop = find_next_stash_drop(
                CONST.STASH_AWS_CONN_ID,
                CONST.get_stash_bucket(),
                GLOBAL_CONST.AWS_CONN_ID,
                GLOBAL_CONST.AWS_S3_BUCKET,
                lake_prefix=source.lake_prefix,
                stash_prefix=source.stash_prefix,
            )
            if drop:
                context["ti"].xcom_push(key="drop_folder", value=drop)
                return PokeReturnValue(is_done=True)
            return PokeReturnValue(is_done=False)

        @task(trigger_rule="none_failed_min_one_success")
        def pull_from_stash(**context):
            drop_folder = _resolve_drop_folder(context)
            stash_bucket = CONST.get_stash_bucket()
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
            context["ti"].xcom_push(key="filename", value=dest_key)
            # Copied regardless: find_next_stash_drop keys off the latest lake
            # file, so skipping the copy would re-serve this drop forever.
            context["ti"].xcom_push(
                key="has_records",
                value=stash_csv_has_records(CONST.STASH_AWS_CONN_ID, stash_bucket, source_key),
            )
            return dest_key

        raw_filename = pull_from_stash()

        @task(outlets=[CONST.ASSET])
        def emit_asset_event(raw_filename: str, **context):
            if not context["ti"].xcom_pull(task_ids="pull_from_stash", key="has_records"):
                raise AirflowSkipException(
                    f"{raw_filename} carries no test records (header-only drop); nothing to emit."
                )
            file_dict = S3FileMetadata.from_s3_filename(raw_filename).__dict__
            merged_file = ensure_dag_params(file_dict, DAG_PARAMS, context)
            throttle_asset_event(
                context,
                dag_id=CONST.PIPELINE_ID,
                sources=["main"],
                queue_key=merged_file["filename"],
                report_ts_nominal=merged_file["delphi_ts"],
            )
            yield Metadata(asset=CONST.ASSET, extra=merged_file)

        exported = emit_asset_event(raw_filename=raw_filename)

        @task(outlets=[CONST.ASSET], trigger_rule="none_failed_min_one_success")
        def add_asset_metadata(**context):
            """Manual/"nothing new" path only -- re-emits the latest already-
            copied file's metadata unchanged (see branch_on_run_type)."""
            filename = _resolve_filename(context)
            file_dict = S3FileMetadata.from_s3_filename(filename).__dict__
            merged_file = ensure_dag_params(file_dict, DAG_PARAMS, context)
            throttle_asset_event(
                context,
                dag_id=CONST.PIPELINE_ID,
                sources=["main"],
                queue_key=merged_file["filename"],
                report_ts_nominal=merged_file["delphi_ts"],
            )
            yield Metadata(asset=CONST.ASSET, extra=merged_file)

        branch = branch_on_run_type()
        sensor = check_for_updates()
        cached_metadata = add_asset_metadata()

        branch >> Label("scheduled") >> sensor >> raw_filename
        branch >> Label("download") >> raw_filename
        branch >> Label("use cached") >> cached_metadata

        raw_filename >> exported

    return quartz_asset()


for _source in CONST.SOURCES:
    make_quartz_asset(_source)
