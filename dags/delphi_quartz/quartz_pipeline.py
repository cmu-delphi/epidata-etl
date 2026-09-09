"""Quartz Instrument antigen test indicator pipeline (covid + flu, shared).

Normalizes the raw daily Instrument test-record export, bins age and derives
positivity per row, aggregates to (zip, day, age_group) counts, geomaps those
counts to nation/hhs/state/county, then computes both the Jeffreys-corrected
raw percent-positive and a 7-day-pooled (with parent-state borrowing at
county level) smoothed percent-positive -- all ported from covidcast-
indicators' `quartz_covidtest` package. See INDICATOR_ANALYSIS_SUMMARY.md for
the full design, what's deliberately out of scope for this first pass
(msa/hrr, megacounties, a device-count signal), and the real-data validation
history.

One dag_id (`CONST.PIPELINE_ID` = "quartz") serves both assays -- the covid
and flu asset-ingestion DAGs (`quartz_asset.py`) both feed the same
`CONST.ASSET`, and `resolve_pipeline_config` below figures out which one
triggered a given run from the lake filename's `metadata` field (the
`lake_prefix` `quartz_asset.py` embeds), the same dispatch shape used by
`nssp_pipeline.py`/the pophive multi-source prototype.
"""

import math
import re
import sys
from datetime import datetime
from pathlib import Path

import pendulum
import structlog
from airflow.sdk import dag, task
from airflow.sdk.exceptions import AirflowFailException

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_quartz.utils.constants as CONST
from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.pipeline.operators.s3_postgres_operator import S3ToPostgresOperator
from dags.common.pipeline.task_groups.versioning import make_versioning_tasks, run_versioning_ingest
from dags.common.pipeline.utils.crosswalk import resolve_crosswalk_table_task
from dags.common.pipeline.utils.helper_functions import (
    drop_temp_tables_by_pattern,
    get_asset_metadata,
    log_rows,
    make_create_schema_task,
    print_asset_metadata,
    resolve_config_bundle,
    run_sql,
)
from dags.delphi_quartz.utils.quartz_tasks import geomap_all_levels, insert_all_signals

logger = structlog.get_logger("quartz_pipeline")


@dag(
    dag_id=CONST.PIPELINE_ID,
    schedule=CONST.ASSET,
    start_date=datetime(2026, 2, 1),
    render_template_as_native_obj=True,
    catchup=False,
    tags=[
        GLOBAL_CONST.TAG_REAL_INDICATOR,
        GLOBAL_CONST.TAG_UNDER_CONSTRUCTION,
        CONST.PIPELINE_ID,
        *[f"{CONST.PIPELINE_ID}_{source.key}" for source in CONST.SOURCES],
        GLOBAL_CONST.TAG_ASSET_CONSUMER,
    ],
    template_searchpath=[
        f"{GLOBAL_CONST.BASE_SQL_PATH}/quartz",
        f"{GLOBAL_CONST.BASE_SQL_PATH}/common",
        f"{GLOBAL_CONST.BASE_SQL_PATH}/common/versioning",
    ],
    max_active_runs=1000,
)
def quartz():
    @task(inlets=[CONST.ASSET], multiple_outputs=True)
    def resolve_pipeline_config(**context):
        """Extract all metadata from the asset event, figure out which assay
        triggered this run, and compute derived table/signal names."""
        triggering_asset_events = context["triggering_asset_events"]
        print_asset_metadata(triggering_asset_events, CONST.ASSET)
        asset_metadata = get_asset_metadata(triggering_asset_events, CONST.ASSET)

        source_date = asset_metadata.get("source_date")
        if source_date is None:
            raise AirflowFailException(
                "Expected 'source_date' in asset metadata but it wasn't present. Check upstream asset events."
            )
        filename = asset_metadata.get("filename")
        if filename is None:
            raise AirflowFailException(
                "Expected 'filename' in asset metadata but it wasn't present. Check upstream asset events."
            )
        file_ts = re.search(r"(\d{8}T\d{6})", filename).group(1).lower()

        # `metadata` is the lake-filename prefix quartz_asset.py's
        # build_lake_filename(lake_prefix=...) embeds (e.g. "covid"/"flu") --
        # same S3FileMetadata field nssp_pipeline.py dispatches on.
        source_key = asset_metadata.get("metadata")
        if source_key not in CONST.SOURCES_BY_LAKE_PREFIX:
            raise AirflowFailException(
                f"Unrecognized quartz source {source_key!r} (from filename {filename!r}); "
                f"expected one of {sorted(CONST.SOURCES_BY_LAKE_PREFIX)}."
            )
        source = CONST.SOURCES_BY_LAKE_PREFIX[source_key]

        versioning_config = resolve_config_bundle(
            GLOBAL_CONST.VERSIONING_CONFIG, triggering_asset_events, CONST.ASSET, context
        )
        return {
            **{k: v for k, v in asset_metadata.items() if k not in versioning_config},
            "file_ts": file_ts,
            "assay": source.key,
            # Covid and flu drops routinely share an identical file_ts -- Quartz
            # exports both assays from the same overnight batch, often down to
            # the same second (confirmed against real drops). Both sources'
            # staging tables live in the same shared `quartz` schema, so a bare
            # file_ts pattern isn't unique enough: one source's cleanup would
            # also match (and drop) the other's still-in-use tables for that
            # run. `%` here is a real SQL LIKE wildcard (drop_temp_tables_by_pattern
            # wraps it as `LIKE '%{pattern}%'`), soaking up the norm_/agg_/geo_*/
            # long_ table-type word that sits between source.key and file_ts.
            "cleanup_pattern": f"{source.key}_%{file_ts}",
            "signal_prefix": source.signal_prefix,
            "pull_table_name": f"{CONST.PIPELINE_ID}_{source.key}_{file_ts}",
            "norm_table_name": f"{CONST.PIPELINE_ID}_{source.key}_norm_{file_ts}",
            "agg_table_name": f"{CONST.PIPELINE_ID}_{source.key}_agg_{file_ts}",
            "geo_table_names": {
                geo: f"{CONST.PIPELINE_ID}_{source.key}_geo_{geo}_{file_ts}" for geo in CONST.GEO_LEVELS
            },
            "long_table_name": f"{CONST.PIPELINE_ID}_{source.key}_long_{file_ts}",
            "versioning_config": versioning_config,
        }

    config = resolve_pipeline_config()
    create_schemas = make_create_schema_task(CONST.PIPELINE_ID)
    crosswalk_table_name = resolve_crosswalk_table_task(version_id=CONST.CROSSWALK_VERSION)

    create_long_table = run_sql.override(task_id="create_long_table")(
        Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/common/create_and_overwrite_tables.sql"),
        params={
            "source": CONST.PIPELINE_ID,
            "table_name": config["long_table_name"],
            "columns": CONST.LONG_TABLE_COLUMNS,
            "overwrite": True,
            "primary_keys": CONST.LONG_TABLE_PRIMARY_KEYS,
        },
    )

    # Permanent, shared across every run for both assays -- never dropped.
    # See constants.py::RAW_RECORDS_TABLE and docs/raw_accumulation_proposal.md.
    create_raw_records_table = run_sql.override(task_id="create_raw_records_table")(
        Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/quartz/create_raw_records_table.sql"),
        params={
            "source": CONST.PIPELINE_ID,
            "table_name": CONST.RAW_RECORDS_TABLE,
            "columns": CONST.RAW_RECORDS_COLUMNS,
        },
    )

    pull_quartz_from_s3 = S3ToPostgresOperator(
        task_id=f"pull_{CONST.PIPELINE_ID}_from_s3",
        s3_bucket=GLOBAL_CONST.AWS_S3_BUCKET,
        s3_key=config["filename"],
        postgres_table_name=f"{CONST.PIPELINE_ID}.{config['pull_table_name']}",
        schema_types=CONST.ALL_SOURCE_COLUMNS,
        mode="drop-create",
        postgres_conn_id=GLOBAL_CONST.PG_CONN_ID,
        aws_conn_id=GLOBAL_CONST.AWS_CONN_ID,
        trigger_rule="none_failed_min_one_success",
    )

    normalize_table = run_sql.override(task_id="normalize_table")(
        Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/quartz/normalize_table.sql"),
        params={
            "source": CONST.PIPELINE_ID,
            "to_table_name": config["norm_table_name"],
            "from_table_name": config["pull_table_name"],
            "assay": config["assay"],
        },
    )

    accumulate_raw_records = run_sql.override(task_id="accumulate_raw_records")(
        Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/quartz/accumulate_raw_records.sql"),
        params={
            "source": CONST.PIPELINE_ID,
            "raw_records_table": CONST.RAW_RECORDS_TABLE,
            "norm_table_name": config["norm_table_name"],
        },
    )

    @task
    def get_affected_dates(norm_table_name: str, **context) -> dict:
        """Every distinct TestDate this run's own drop touched.

        raw_records accumulation re-derives each of these dates' aggregates
        from the full accumulated history (every drop that's ever touched
        it), not just this run's own partial contribution -- see
        docs/raw_accumulation_proposal.md. Usually one date, sometimes
        several if this drop carried stragglers for older dates too (real
        drops have spanned up to 90 days back).

        `today_date` (the max of these) is what the smoothed-signal step
        stays restricted to -- see insert_all_signals' today_date docstring.
        """
        pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
        rows = pg_hook.get_records(
            f"SELECT DISTINCT time_value FROM {CONST.PIPELINE_ID}.{norm_table_name} "
            "WHERE time_value IS NOT NULL ORDER BY time_value"
        )
        dates = [row[0].isoformat() for row in rows]
        if not dates:
            raise AirflowFailException(f"No valid time_value rows found in {norm_table_name}; nothing to aggregate.")
        return {"affected_dates": dates, "today_date": dates[-1]}

    affected = get_affected_dates(norm_table_name=config["norm_table_name"])

    aggregate_by_zip = run_sql.override(task_id="aggregate_by_zip")(
        Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/quartz/aggregate_by_zip.sql"),
        params={
            "source": CONST.PIPELINE_ID,
            "to_table_name": config["agg_table_name"],
            "raw_records_table": CONST.RAW_RECORDS_TABLE,
            "assay": config["assay"],
            "affected_dates": affected["affected_dates"],
            "age_groups": CONST.AGE_GROUPS,
        },
    )

    @task
    def log_load_rowcounts(pull_table_name, norm_table_name, agg_table_name, **context):
        pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
        log_rows(pg_hook, CONST.PIPELINE_ID, pull_table_name, step="raw_loaded")
        log_rows(pg_hook, CONST.PIPELINE_ID, norm_table_name, step="normalized")
        log_rows(pg_hook, CONST.PIPELINE_ID, agg_table_name, step="aggregated_by_zip")

    log_counts = log_load_rowcounts(
        pull_table_name=config["pull_table_name"],
        norm_table_name=config["norm_table_name"],
        agg_table_name=config["agg_table_name"],
    )

    geomapped = geomap_all_levels(
        agg_table_name=config["agg_table_name"],
        geo_table_names=config["geo_table_names"],
        crosswalk_table_name=crosswalk_table_name,
    )
    signals_inserted = insert_all_signals(
        geo_table_names=config["geo_table_names"],
        long_table_name=config["long_table_name"],
        crosswalk_table_name=crosswalk_table_name,
        signal_prefix=config["signal_prefix"],
        today_date=affected["today_date"],
    )

    versioning_tasks = make_versioning_tasks(
        PG_CONN_ID=GLOBAL_CONST.PG_CONN_ID,
        DAG_ID=CONST.PIPELINE_ID,
        schema=CONST.VERSIONING_SCHEMA,
        source_table_name=config["long_table_name"],
        report_ts_nominal=config["source_date"],
        raw_file_name=config["filename"],
        versioning_config=config["versioning_config"],
    )

    @task(max_active_tis_per_dag=1)
    def propagate_correction_if_needed(long_table_name: str, source_date: str, versioning_config: dict, **context):
        """Re-submit this run's own corrected rows at the latest known
        report_ts_nominal too, if this run's own date is already behind it.

        Normal in-order processing (including a proper single-pass backfill)
        never hits this: a drop's own report_ts_nominal is, by construction,
        always the latest the system has seen at the moment it's first
        processed, so its corrections already become current immediately --
        no propagation needed. This only fires for genuinely out-of-order
        reprocessing: a deliberate patch/re-run of old data after newer data
        is already live, or replaying an overlapping backfill window (see
        docs/raw_accumulation_proposal.md's "Known gap" section for the real
        example that surfaced this, including why the versioned table
        correctly -- not buggily -- leaves the old value as current until
        something re-derives that specific key again).

        Reuses versioning.run_versioning_ingest directly rather than a
        second full make_versioning_tasks task group: the queue/refresh/
        finalize/dequeue machinery in that group exists to coordinate
        *separate* drops against each other, which isn't what this is --
        it's a direct continuation of this same run's already-completed
        ingest, correcting the same rows a second time at a later nominal
        point. Still reuses the exact same ingest-*.sql steps (ingest-setup
        through ingest-insert) that `versioning_ingest_task` calls, so it
        gets the same bitemporal split/update correctness for free.

        max_active_tis_per_dag=1 self-serializes this task the same way
        versioning_ingest_task is -- but Airflow's per-task-id limit doesn't
        extend across the two different task ids, so this and another run's
        *normal* versioning_ingest_task could in principle still overlap.
        Known, accepted residual risk given how narrow and low-frequency this
        path is (out-of-order reprocessing only) -- not fully eliminated.
        """
        pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
        max_known = pg_hook.get_first(
            f"SELECT MAX(report_ts_nominal) FROM versioning.pipeline_runs "
            f"WHERE dag_name = '{CONST.PIPELINE_ID}' AND version_table_name = 'main'"
        )[0]
        this_nominal = pendulum.from_format(source_date, "YYYYMMDD")
        if max_known is None or this_nominal.date() >= pendulum.instance(max_known).date():
            logger.info(
                "This run's report_ts_nominal is already the latest known; nothing to propagate.",
                source_date=source_date,
                max_known=str(max_known),
            )
            return

        logger.info(
            "Propagating this run's corrected values to the latest known report_ts_nominal.",
            source_date=source_date,
            max_known=str(max_known),
        )
        column_types = CONST.VERSIONING_SCHEMA["column_types"]
        params = {
            "pipeline_run_schema": "versioning",
            "dag_schema": CONST.PIPELINE_ID,
            "dag_run_id": context["run_id"],
            "raw_file_name": f"propagated-correction:{context['run_id']}",
            "source_table_name": long_table_name,
            "version_table_name": "main",
            "report_ts_nominal": max_known.isoformat(),
            "report_ts_actual": pendulum.now(tz="UTC").to_datetime_string(),
            "primary_keys": CONST.VERSIONING_SCHEMA["primary_keys"],
            "all_columns": list(column_types.keys()),
            "column_types": column_types,
            "value_columns": CONST.VERSIONING_SCHEMA["value_columns"],
            "value_tolerance": math.sqrt(sys.float_info.epsilon),
            "metadata_keys": CONST.VERSIONING_SCHEMA["metadata_keys"],
            "partition_values": CONST.VERSIONING_SCHEMA["partition_values"] or [],
            "init_versioning_with_indices": versioning_config.get("init_versioning_with_indices", True),
            **versioning_config,
        }
        run_versioning_ingest(
            pg_hook, params, context, make_metadata_tables=versioning_config.get("build_metadata_tables", True)
        )

    propagate_correction = propagate_correction_if_needed(
        long_table_name=config["long_table_name"],
        source_date=config["source_date"],
        versioning_config=config["versioning_config"],
    )

    cleanup = drop_temp_tables_by_pattern(
        CONST.PIPELINE_ID, GLOBAL_CONST.PG_CONN_ID, config["drop_temp_tables"], config["cleanup_pattern"]
    )

    config >> create_schemas >> [create_long_table, create_raw_records_table, pull_quartz_from_s3]
    pull_quartz_from_s3 >> normalize_table
    [create_raw_records_table, normalize_table] >> accumulate_raw_records >> affected >> aggregate_by_zip >> log_counts
    [create_long_table, log_counts] >> geomapped >> signals_inserted
    signals_inserted >> versioning_tasks["before"] >> versioning_tasks["after"] >> propagate_correction >> cleanup


quartz()

if __name__ == "__main__":
    quartz().test()
