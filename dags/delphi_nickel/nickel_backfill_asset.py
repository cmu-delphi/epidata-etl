"Each run represents a backfill of the nickel files in the S3 bucket."

from datetime import date, datetime

import pendulum
import structlog
from airflow.sdk import Metadata, Param, dag, task

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_nickel.utils.constants as CONST
from dags.common.asset.utils.helper_functions import (
    apply_backfill_order_flags,
    ensure_dag_params,
    get_s3_all_files_metadata,
    throttle_asset_event,
)
from dags.delphi_nickel.utils.history_chunks import plan_history_chunks, run_key

DAG_PARAMS = (
    GLOBAL_CONST.VERSIONING_DAG_RUN_PARAMS
    | GLOBAL_CONST.DAG_CONTROL_PARAMS
    | GLOBAL_CONST.BACKFILL_DAG_RUN_PARAMS
    | {
        # apply_backfill_order_flags stamps this per entry, and it rides to the
        # pipeline in the asset event extra.
        "time_window_days": Param(
            default=CONST.TIME_WINDOW_DAYS,
            type="integer",
            description=(
                "Days of history each replayed pull contributes, counting back from its "
                "source date. -1 processes a pull in full."
            ),
        ),
        "bootstrap_full_history": Param(
            default=True,
            type="boolean",
            description=(
                "Run the first pull of the backfill with time_window_days=-1 so it ingests all of "
                "history. Turn off to window every pull, for example when the full run is too big "
                "and the history will come from a history load instead."
            ),
        ),
        "history_chunk_days": Param(
            default=0,
            type="integer",
            minimum=0,
            description=(
                "History load. When > 0, take only the latest pull in the date range and process its "
                "full history in chunks of this many days, newest first, all versioned under the "
                "source date of that pull. 0 runs a normal backfill. See README § History load."
            ),
        ),
        "history_start_date": Param(
            default="2010-01-01",
            type="string",
            format="date",
            description="History load only: the oldest reference_date to process.",
        ),
    }
)


@dag(
    dag_id="nickel_asset_backfill",
    schedule=None,
    start_date=datetime(2024, 4, 17),
    catchup=False,
    tags=["indicator", "nickel", "backfill"],
    params=DAG_PARAMS,
)
def nickel_backfill_dag():
    @task
    def get_files_list(**context):
        logger = structlog.get_logger("airflow.task")
        start_date = pendulum.from_format(context["params"]["start_date"], "YYYY-MM-DD")
        end_date = pendulum.from_format(context["params"]["end_date"], "YYYY-MM-DD")
        load_all_files = context["params"]["load_all_files"]
        first_valid_date = pendulum.from_format(CONST.FIRST_VALID_SOURCE_DATE, "YYYY-MM-DD")
        if start_date < first_valid_date:
            logger.warning(
                "start_date is before the first valid Nickel drop; using the first valid date",
                requested_start_date=start_date.to_date_string(),
                first_valid_date=first_valid_date.to_date_string(),
            )
            start_date = first_valid_date
        logger.info(
            "Listing nickel files in S3",
            start_date=start_date.to_date_string(),
            end_date=end_date.to_date_string(),
            load_all_files=load_all_files,
        )

        all_s3_files = get_s3_all_files_metadata(
            GLOBAL_CONST.AWS_CONN_ID, GLOBAL_CONST.AWS_S3_BUCKET, CONST.PIPELINE_ID
        )
        s3_files = [
            s3_file
            for s3_file in all_s3_files
            if start_date <= pendulum.from_format(s3_file.source_date, "YYYYMMDD", tz="UTC") <= end_date
        ]
        logger.info(
            "Filtered S3 files to date range",
            files_in_s3=len(all_s3_files),
            files_in_range=len(s3_files),
            earliest_in_s3=min((f.source_date for f in all_s3_files), default=None),
            latest_in_s3=max((f.source_date for f in all_s3_files), default=None),
        )

        if not load_all_files:
            latest_file_by_date = {}
            for s3_file in s3_files:
                existing_file = latest_file_by_date.get(s3_file.source_date)
                if existing_file is None or s3_file.delphi_ts > existing_file.delphi_ts:
                    latest_file_by_date[s3_file.source_date] = s3_file
            superseded = sorted({f.filename for f in s3_files} - {f.filename for f in latest_file_by_date.values()})
            if superseded:
                logger.info("Skipping files superseded by a later pull on the same date", files=superseded)
            s3_files = list(latest_file_by_date.values())

        result = sorted(
            (s3_file.__dict__ for s3_file in s3_files), key=lambda f: (f["source_date"], str(f["delphi_ts"]))
        )
        history_chunk_days = context["params"]["history_chunk_days"]
        if history_chunk_days > 0 and result:
            latest_pull = result[-1]
            result = plan_history_chunks(
                latest_pull, date.fromisoformat(context["params"]["history_start_date"]), history_chunk_days
            )
            logger.info("History load: one pull split into chunks", s3_key=latest_pull["filename"], chunks=len(result))
            # No date_key: each chunk already carries its own time_window_days.
            apply_backfill_order_flags(result, context)
        else:
            apply_backfill_order_flags(
                result,
                context,
                date_key="source_date",
                first_entry_full_scan=context["params"]["bootstrap_full_history"],
            )

        if not result:
            logger.warning("No nickel files in date range; nothing to backfill")
            return result
        for position, file_dict in enumerate(result):
            logger.info(
                "Planned asset event",
                position=position,
                s3_key=file_dict["filename"],
                source_date=file_dict["source_date"],
                chunk_start=file_dict.get("chunk_start"),
                chunk_end=file_dict.get("chunk_end"),
                build_metadata_tables=file_dict.get("build_metadata_tables"),
                finalize_versioning_with_indices=file_dict.get("finalize_versioning_with_indices"),
            )
        logger.info(
            "Backfill plan ready",
            file_count=len(result),
            first_source_date=result[0]["source_date"],
            last_source_date=result[-1]["source_date"],
        )
        return result

    @task(
        outlets=[CONST.ASSET],
        map_index_template="{{ file_dict.filename }} {{ file_dict.chunk_start or '' }}",
        max_active_tis_per_dag=1,
    )
    def create_asset_events(file_dict, **context):
        file_dict["init_versioning_with_indices"] = False
        merged_file = ensure_dag_params(file_dict, DAG_PARAMS, context)
        logger = structlog.get_logger("airflow.task").bind(
            s3_key=merged_file["filename"], source_date=merged_file["source_date"]
        )
        logger.info(
            "Waiting to emit asset event",
            queue_throttle_assets=merged_file.get("queue_throttle_assets"),
            max_concurrent_pipeline_runs=merged_file.get("max_concurrent_pipeline_runs"),
        )
        throttle_asset_event(
            context,
            dag_id=CONST.PIPELINE_ID,
            # One queue: one file source, one versioning table.
            sources=["main"],
            queue_key=run_key(merged_file["filename"], merged_file.get("chunk_start"), merged_file.get("chunk_end")),
            report_ts_nominal=pendulum.from_format(merged_file["source_date"], "YYYYMMDD"),
        )
        logger.info("Emitting asset event")
        yield Metadata(asset=CONST.ASSET, extra=merged_file)

    # Emits in map_index (list) order, so the list must be sorted; see docs/BACKFILL_ORDERING.md.
    create_asset_events.expand(file_dict=get_files_list())


nickel_backfill_dag()
