"""Quartz Instrument antigen test indicator pipeline (covid + flu, shared).

Normalizes the raw daily Instrument test-record export, folds it into the
persistent `quartz_raw_records` table, re-aggregates whatever TestDates the
drop touched from the *whole* accumulated pile (not just this drop's own
rows), geomaps those counts to nation/hhs/state/county, then computes both
the Jeffreys-corrected raw percent-positive and a 7-day-pooled (with
parent-state borrowing at county level) smoothed percent-positive -- all
ported from covidcast-indicators' `quartz_covidtest` package. See
INDICATOR_ANALYSIS_SUMMARY.md for the full design.

The persistent raw table (rather than treating each drop as a self-contained
delivery) matters because Quartz's raw feed isn't a finished aggregate the
way most vendors' deliveries are: a TestDate's true count can arrive split
across several drops over time (stragglers observed up to 90 days late), so
no single drop is ever "the complete picture" for a date on its own. This
DAG plays the role a vendor like Nickel's own database plays for them: it
keeps the growing raw pile and re-derives a date's true value from the
*whole* pile whenever a new record for it arrives. See
docs/raw_accumulation_proposal.md for the full history of why this design
exists.

`quartz_asset.py` (one DAG per assay) only notices a new stash drop and
copies it into our own managed lake -- from there this pipeline ingests it
exactly like it would any other vendor's raw file: one file, one nominal
date (the drop's own receipt time, not any TestDate embedded in the
records). `quartz_{key}_backfill_asset` copies historical drops into the
lake and emits asset events directly (mirroring nrevss/nhsn's backfills),
so it never depends on `quartz_asset.py` being active either.

One dag_id (`CONST.PIPELINE_ID` = "quartz") serves both assays -- both
assays' asset-ingestion DAGs feed the same `CONST.ASSET`, and
`resolve_pipeline_config` below figures out which one triggered a given run
from the raw file's own lake path (the `metadata` field embeds
`lake_prefix`, e.g. "covid"/"flu"), the same dispatch shape used by
`nssp_pipeline.py`/the pophive multi-source prototype.
"""

from datetime import datetime
from pathlib import Path

from airflow.sdk import dag, task
from airflow.sdk.exceptions import AirflowFailException

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_quartz.utils.constants as CONST
from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.pipeline.operators.s3_postgres_operator import S3ToPostgresOperator
from dags.common.pipeline.task_groups.versioning import make_versioning_tasks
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
        """Extract all metadata from the triggering raw file, figure out
        which assay produced it, and compute derived table/signal names."""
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
        file_ts = filename.rsplit("/", 1)[-1].split(".", 1)[0]

        # `metadata` is the raw lake filename's prefix quartz_asset.py's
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
            "assay": source.key,
            # Covid and flu drops routinely share an identical file_ts -- Quartz
            # exports both assays from the same overnight batch, often down to
            # the same second. Both sources' staging tables live in the same
            # shared `quartz` schema, so a bare file_ts pattern isn't unique
            # enough: one source's cleanup would also match (and drop) the
            # other's still-in-use tables for that run.
            "cleanup_pattern": f"{source.key}_%{file_ts}",
            "signal_prefix": source.signal_prefix,
            "pull_table_name": f"{CONST.PIPELINE_ID}_{source.key}_pull_{file_ts}",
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

    # An ordinary vendor-file pull -- quartz_asset.py only copied the raw drop
    # into the lake, so this is exactly what pull_*_from_s3 looks like for
    # any other source in this repo.
    pull_quartz_from_s3 = S3ToPostgresOperator(
        task_id="pull_quartz_from_s3",
        s3_bucket=GLOBAL_CONST.AWS_S3_BUCKET,
        s3_key=config["filename"],
        postgres_table_name=f"{CONST.PIPELINE_ID}.{config['pull_table_name']}",
        schema_types=CONST.ALL_SOURCE_COLUMNS,
        mode="drop-create",
        postgres_conn_id=GLOBAL_CONST.PG_CONN_ID,
        aws_conn_id=GLOBAL_CONST.AWS_CONN_ID,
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

    @task(multiple_outputs=True)
    def get_affected_dates(norm_table_name: str, source_date: str, **context) -> dict:
        """Every distinct TestDate this drop touched, within MAX_REVISION_LAG_DAYS of the drop.

        These are the dates whose true aggregate might have just changed and
        need re-deriving from the full accumulated raw-record table --
        usually just one date, sometimes several if this drop carried
        stragglers for older dates too (real drops have spanned up to 90
        days back). See docs/raw_accumulation_proposal.md.

        `today_date` (the max of these) is what the smoothed-signal step
        stays restricted to -- see insert_all_signals' today_date docstring.
        """
        pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
        rows = pg_hook.get_records(
            f"SELECT DISTINCT time_value FROM {CONST.PIPELINE_ID}.{norm_table_name} "
            "WHERE time_value >= %s::date - %s ORDER BY time_value",
            parameters=(source_date, CONST.MAX_REVISION_LAG_DAYS),
        )
        dates = [row[0].isoformat() for row in rows]
        if not dates:
            raise AirflowFailException(
                f"No time_value rows in {norm_table_name} within {CONST.MAX_REVISION_LAG_DAYS} days "
                f"of drop {source_date}; nothing to aggregate."
            )
        return {"affected_dates": dates, "today_date": dates[-1]}

    affected = get_affected_dates(norm_table_name=config["norm_table_name"], source_date=config["source_date"])

    # Re-derives (zip, day, age_group) counts for every affected date from the
    # *whole* accumulated quartz_raw_records table -- not just this drop's own
    # rows -- so a straggler landing for an already-published date is additive
    # rather than a partial replacement. See docs/raw_accumulation_proposal.md.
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

    cleanup = drop_temp_tables_by_pattern(
        CONST.PIPELINE_ID, GLOBAL_CONST.PG_CONN_ID, config["drop_temp_tables"], config["cleanup_pattern"]
    )

    config >> create_schemas >> [create_long_table, create_raw_records_table, pull_quartz_from_s3]
    pull_quartz_from_s3 >> normalize_table
    [create_raw_records_table, normalize_table] >> accumulate_raw_records >> affected >> aggregate_by_zip >> log_counts
    [create_long_table, log_counts] >> geomapped >> signals_inserted
    signals_inserted >> versioning_tasks["before"] >> versioning_tasks["after"] >> cleanup


quartz()

if __name__ == "__main__":
    quartz().test()
