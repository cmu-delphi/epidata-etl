"""Manage the datalake asset for the Quartz Instrument antigen tests (covid + flu).

Two jobs, both per assay: (1) notice a new raw drop in the private stash and
re-home it into our own managed lake -- unlike every other source in this
repo, Quartz data doesn't arrive via any fetch this DAG performs itself, an
external process deposits it under `{stash_prefix}/{YYYY_MM_DD_HH_MM}/*.csv`
(see `constants.SOURCES`); and (2) fold that drop's rows into the persistent
`quartz_raw_records` table and figure out which dates it touched.

That second job is the reason this DAG exists as a *separate* thing from
`quartz_pipeline.py`, and is worth explaining. Quartz's raw feed isn't a
vendor's own finished aggregate the way most sources' are (see
docs/raw_accumulation_proposal.md) -- it's individual atomic test records,
and a TestDate's true count can arrive split across several drops over time
(stragglers observed up to 90 days late). No single drop is ever "the
complete picture" for a date; only the accumulated pile of every drop that's
ever touched it is. So this DAG plays the role a vendor like Nickel's own
database plays for them: it keeps the growing raw pile (`quartz_raw_records`)
and figures out which TestDates a drop's own rows touched
(`get_affected_dates`) -- `quartz_pipeline.py` re-derives each of those
dates' true value from the *whole* pile itself, then geomaps/computes
signals/versions, using this drop's own S3 metadata (receipt time, not any
date embedded in the records) as its `report_ts_nominal`, same as it would
for any other vendor's file.

One dag_id per assay (`make_quartz_asset`, looped over `CONST.SOURCES` below)
so each can be paused/scheduled independently -- mirrors
`delphi_claims_data.claims_asset.make_claims_asset`. Both feed the same
shared `CONST.ASSET`, which the single `quartz` pipeline DAG consumes,
dispatching internally by which assay produced the triggering drop (see
`quartz_pipeline.py`).

IMPORTANT -- unlike every other source in this repo, `quartz_{key}_backfill_asset`
cannot run independently of this DAG: it drives this DAG directly, per
historical drop (see `quartz_backfill_asset.py`), because the
accumulate/affected-dates logic above only lives here. That rules out the
usual "pause the live ingestion DAG before running its backfill" SOP other
pipelines rely on -- a paused DAG's triggered runs stay queued and never
execute their tasks (this is Airflow's own scheduler behavior, not specific
to `TriggerDagRunOperator`; confirmed against `airflow dags trigger`'s own
documented behavior), so `quartz_{key}_backfill_asset` would just hang
waiting on a run that can never start.

Instead, `queue_throttle_assets` defaults to True here (see
`_QUEUE_ORDERING_OVERRIDE_PARAMS` below), for live runs too, not just
backfill's. `wait_for_queue_ordering` (in `make_versioning_tasks`) enforces
`report_ts_nominal` ordering based on what's actually sitting in
`run_queue`, regardless of which DAG run put it there or whether anything
was ever paused -- so a live run's pipeline versioning step correctly waits
behind any earlier-dated backfill entry still queued, without needing live
ingestion to be paused at all. See `quartz_backfill_asset.py`'s module
docstring for the full picture.
"""

import re
from datetime import datetime
from pathlib import Path

import pendulum
from airflow.sdk import Label, Metadata, Param, dag, task
from airflow.sdk.bases.sensor import PokeReturnValue
from airflow.sdk.exceptions import AirflowFailException

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_quartz.utils.constants as CONST
from dags.common.asset.utils.data_loading import load_from_s3_to_s3
from dags.common.asset.utils.helper_functions import (
    S3FileMetadata,
    ensure_dag_params,
    get_s3_latest_file_metadata,
    throttle_asset_event,
)
from dags.common.core.constants import TIMESTAMP_FORMAT
from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.pipeline.operators.s3_postgres_operator import S3ToPostgresOperator
from dags.common.pipeline.utils.helper_functions import drop_temp_tables_by_pattern, run_sql
from dags.delphi_quartz.utils.quartz_stash_client import build_lake_filename, find_next_stash_drop, get_stash_csv_key

# Every other backfill DAG in this repo emits the asset event itself, so it
# sets DEFAULT_VERSIONING_CONFIG_BUNDLE's overrides (init_versioning_with_indices=False
# for speed, build_metadata_tables/finalize_versioning_with_indices=True only on
# the last event of a run) directly on that event's own metadata -- see
# apply_backfill_order_flags. quartz_{key}_backfill_asset can't do that anymore:
# it drives *this* DAG per historical drop, which is the thing that actually
# emits the asset event downstream. So these need to survive one extra hop, as
# trigger conf into this DAG's own params, picked up by emit_asset_event below
# via the same ensure_dag_params mechanism every other param already uses.
# Defaults match DEFAULT_VERSIONING_CONFIG_BUNDLE exactly, so live (non-backfill)
# runs are unaffected -- they'd resolve to the same values via fallback anyway.
_VERSIONING_OVERRIDE_PARAMS = {
    "init_versioning_with_indices": Param(True, type="boolean"),
    "build_metadata_tables": Param(True, type="boolean"),
    "finalize_versioning_with_indices": Param(True, type="boolean"),
}

# DAG_CONTROL_PARAMS defaults queue_throttle_assets to False -- fine for most
# sources ("one-off events don't need throttling"), but not here.
# quartz_{key}_backfill_asset drives *this* DAG directly instead of running
# fully independently the way every other pipeline's backfill does, so live
# and backfill runs can genuinely interleave -- and pausing this DAG during
# backfill does NOT protect against that: a paused DAG's triggered runs stay
# queued and never execute their tasks (confirmed against `airflow dags
# trigger --help`'s own documented behavior), so backfill's own
# TriggerDagRunOperator calls would just hang if this DAG were paused.
# Instead, live runs default to the *same* queue_throttle_assets=True
# backfill already uses: wait_for_queue_ordering enforces report_ts_nominal
# ordering based on what's actually in run_queue, independent of which DAG
# run created an entry or whether anything was ever paused -- see
# quartz_backfill_asset.py's module docstring for the full picture.
_QUEUE_ORDERING_OVERRIDE_PARAMS = {
    GLOBAL_CONST.QUEUE_THROTTLE_ASSETS_PARAM_KEY: Param(True, type="boolean"),
}

DAG_PARAMS = (
    GLOBAL_CONST.VERSIONING_DAG_RUN_PARAMS
    | GLOBAL_CONST.DAG_CONTROL_PARAMS
    | _VERSIONING_OVERRIDE_PARAMS
    | _QUEUE_ORDERING_OVERRIDE_PARAMS
)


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
        template_searchpath=[f"{GLOBAL_CONST.BASE_SQL_PATH}/quartz"],
    )
    def quartz_asset():
        @task.branch
        def branch_on_run_type(**context):
            if re.search("manual", context["run_id"]):
                # An explicit drop_folder in the trigger conf bypasses "find
                # the next uncopied drop" entirely -- this is how
                # quartz_{key}_backfill_asset drives this DAG over a specific
                # historical range (each historical drop needs to go through
                # the same accumulate/re-aggregate path a live one does, not
                # bypass it -- see this module's docstring), and it's also
                # how a specific drop can be manually reprocessed.
                explicit_drop_folder = context["params"].get("drop_folder")
                if explicit_drop_folder:
                    context["ti"].xcom_push(key="drop_folder", value=explicit_drop_folder)
                    return "pull_from_stash"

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

                # Nothing new in the stash -- re-emit metadata for the latest
                # already-copied RAW lake file, paired with a freshly
                # recomputed affected_dates (see add_asset_metadata), so
                # downstream consumers can still be (re)triggered manually.
                latest_file = get_s3_latest_file_metadata(
                    GLOBAL_CONST.AWS_CONN_ID,
                    GLOBAL_CONST.AWS_S3_BUCKET,
                    CONST.PIPELINE_ID,
                    metadata_prefix=source.lake_prefix,
                )
                if latest_file is None:
                    raise AirflowFailException("No new stash drop, and no prior drop to re-emit.")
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
            return dest_key

        raw_filename = pull_from_stash()

        @task(multiple_outputs=True)
        def resolve_names(**context) -> dict:
            """Derived staging-table names, computed once at task-execution
            time and shared via XCom -- NOT a bare module-level variable.

            A plain `pendulum.now()` assigned directly in the DAG body gets
            re-evaluated every time Airflow re-parses this file, which
            happens on essentially every task's own worker process -- so
            different tasks in the *same* run would each compute a
            different timestamp and silently build mismatched table names
            (confirmed for real: pull_raw_into_postgres and normalize
            disagreed on the table name by several seconds during testing,
            an UndefinedTable error). Routing it through one task's return
            value, like resolve_pipeline_config does in quartz_pipeline.py,
            fixes this the same way it's already fixed there.
            """
            ts = pendulum.now(tz="UTC").format(TIMESTAMP_FORMAT).lower()
            return {
                "pull_table_name": f"{CONST.PIPELINE_ID}_{source.key}_pull_{ts}",
                "norm_table_name": f"{CONST.PIPELINE_ID}_{source.key}_norm_{ts}",
                "cleanup_pattern": f"{source.key}_%{ts}",
            }

        names = resolve_names()

        pull_raw_into_postgres = S3ToPostgresOperator(
            task_id="pull_raw_into_postgres",
            s3_bucket=GLOBAL_CONST.AWS_S3_BUCKET,
            s3_key=raw_filename,
            postgres_table_name=f"{CONST.PIPELINE_ID}.{names['pull_table_name']}",
            schema_types=CONST.ALL_SOURCE_COLUMNS,
            mode="drop-create",
            postgres_conn_id=GLOBAL_CONST.PG_CONN_ID,
            aws_conn_id=GLOBAL_CONST.AWS_CONN_ID,
        )

        normalize = run_sql.override(task_id="normalize")(
            Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/quartz/normalize_table.sql"),
            params={
                "source": CONST.PIPELINE_ID,
                "to_table_name": names["norm_table_name"],
                "from_table_name": names["pull_table_name"],
                "assay": source.key,
            },
        )

        create_raw_records_table = run_sql.override(task_id="create_raw_records_table")(
            Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/quartz/create_raw_records_table.sql"),
            params={
                "source": CONST.PIPELINE_ID,
                "table_name": CONST.RAW_RECORDS_TABLE,
                "columns": CONST.RAW_RECORDS_COLUMNS,
            },
        )

        accumulate = run_sql.override(task_id="accumulate_raw_records")(
            Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/quartz/accumulate_raw_records.sql"),
            params={
                "source": CONST.PIPELINE_ID,
                "raw_records_table": CONST.RAW_RECORDS_TABLE,
                "norm_table_name": names["norm_table_name"],
            },
        )

        @task
        def get_affected_dates(norm_table_name: str, **context) -> list[str]:
            """Every distinct TestDate this drop touched.

            These are the dates whose true aggregate might have just changed
            and need re-deriving from the full accumulated raw-record table --
            usually just one date, sometimes several if this drop carried
            stragglers for older dates too (real drops have spanned up to 90
            days back). See docs/raw_accumulation_proposal.md.
            """
            pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
            rows = pg_hook.get_records(
                f"SELECT DISTINCT time_value FROM {CONST.PIPELINE_ID}.{norm_table_name} "
                "WHERE time_value IS NOT NULL ORDER BY time_value"
            )
            dates = [row[0].isoformat() for row in rows]
            if not dates:
                raise AirflowFailException(f"No valid time_value rows found in {norm_table_name}; nothing to deliver.")
            return dates

        affected_dates = get_affected_dates(norm_table_name=names["norm_table_name"])

        @task(outlets=[CONST.ASSET])
        def emit_asset_event(raw_filename: str, affected_dates: list[str], **context):
            """Emit the asset event `quartz_pipeline.py` watches, carrying
            this drop's own S3 metadata (receipt time, not any TestDate
            embedded in the records, and not "now" at emit time) plus the
            `affected_dates` this drop's rows touched. `quartz_pipeline.py`
            re-derives each of those dates from the accumulated
            `quartz_raw_records` table itself -- no aggregate table or file
            is built here anymore. See this module's docstring.

            Using the raw file's own S3FileMetadata (built from its lake
            path, which embeds the drop's own timestamp -- see
            build_lake_filename) rather than pendulum.now() here matters for
            more than tidiness: this task can run driven by
            quartz_{key}_backfill_asset, replaying drops from years ago, and
            report_ts_nominal needs to reflect when that drop actually
            happened, not whenever the backfill got around to processing it
            -- the same convention every other backfill DAG in this repo
            already follows (see apply_backfill_order_flags's callers). For
            live processing this is a wash: the drop's own timestamp and
            "now" are minutes apart at most.
            """
            file_dict = S3FileMetadata.from_s3_filename(raw_filename).__dict__
            file_dict["affected_dates"] = affected_dates
            merged_file = ensure_dag_params(file_dict, DAG_PARAMS, context)
            throttle_asset_event(
                context,
                dag_id=CONST.PIPELINE_ID,
                sources=["main"],
                queue_key=merged_file["filename"],
                report_ts_nominal=merged_file["delphi_ts"],
            )
            yield Metadata(asset=CONST.ASSET, extra=merged_file)

        exported = emit_asset_event(raw_filename=raw_filename, affected_dates=affected_dates)

        cleanup = drop_temp_tables_by_pattern(
            CONST.PIPELINE_ID, GLOBAL_CONST.PG_CONN_ID, True, names["cleanup_pattern"]
        )

        @task(
            outlets=[CONST.ASSET],
            trigger_rule="none_failed_min_one_success",
        )
        def add_asset_metadata(**context):
            """Manual/"nothing new" path only (see branch_on_run_type) --
            re-emits the latest already-copied raw file's metadata, paired
            with a freshly derived single-date affected_dates (the latest
            TestDate this assay has ever recorded), since there's no per-run
            norm_table left to compute it from on this path."""
            filename = _resolve_filename(context)
            pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
            table_exists = (
                pg_hook.get_first(f"SELECT to_regclass('{CONST.PIPELINE_ID}.{CONST.RAW_RECORDS_TABLE}')")[0]
                is not None
            )
            row = (
                pg_hook.get_first(
                    f"SELECT MAX(time_value) FROM {CONST.PIPELINE_ID}.{CONST.RAW_RECORDS_TABLE} WHERE assay = %s",
                    parameters=(source.key,),
                )
                if table_exists
                else None
            )
            if row is None or row[0] is None:
                raise AirflowFailException(
                    f"No rows in {CONST.RAW_RECORDS_TABLE} for assay={source.key!r}; nothing to deliver."
                )
            file_dict = S3FileMetadata.from_s3_filename(filename).__dict__
            file_dict["affected_dates"] = [row[0].isoformat()]
            merged_file = ensure_dag_params(file_dict, DAG_PARAMS, context)
            throttle_asset_event(
                context,
                dag_id=CONST.PIPELINE_ID,
                sources=["main"],
                queue_key=merged_file["filename"],
                report_ts_nominal=pendulum.from_format(merged_file["source_date"], "YYYYMMDD"),
            )
            yield Metadata(asset=CONST.ASSET, extra=merged_file)

        branch = branch_on_run_type()
        sensor = check_for_updates()
        cached_metadata = add_asset_metadata()

        branch >> Label("scheduled") >> sensor >> raw_filename
        branch >> Label("download") >> raw_filename
        branch >> Label("use cached") >> cached_metadata

        raw_filename >> pull_raw_into_postgres >> normalize
        [create_raw_records_table, normalize] >> accumulate >> affected_dates >> exported >> cleanup

    return quartz_asset()


for _source in CONST.SOURCES:
    make_quartz_asset(_source)
