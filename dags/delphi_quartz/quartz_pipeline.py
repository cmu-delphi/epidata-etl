"""Quartz Instrument antigen test indicator pipeline (covid + flu, shared).

Aggregates the (zip, day, age_group) counts for whatever dates a drop
touched, geomaps them to nation/hhs/state/county, then computes both the
Jeffreys-corrected raw percent-positive and a 7-day-pooled (with
parent-state borrowing at county level) smoothed percent-positive -- all
ported from covidcast-indicators' `quartz_covidtest` package. See
INDICATOR_ANALYSIS_SUMMARY.md for the full design, and
docs/raw_accumulation_proposal.md for why aggregation lives here.

This pipeline reads the accumulated `quartz_raw_records` table directly --
it does NOT receive a pre-aggregated delivery file. `quartz_asset.py` folds
each drop's rows into that persistent table and figures out which TestDates
the drop touched (`affected_dates`), passing that list through as asset
metadata alongside the drop's own S3 file metadata (receipt time, not any
TestDate embedded in the records). This DAG's own `aggregate_by_zip` step
re-derives each of those dates' true value from the *whole* accumulated
pile -- see `quartz_asset.py`'s module docstring for why no single drop is
ever "the complete picture" for a date on its own.

One dag_id (`CONST.PIPELINE_ID` = "quartz") serves both assays -- both
assays' asset-ingestion DAGs (`quartz_asset.py`) feed the same `CONST.ASSET`,
and `resolve_pipeline_config` below figures out which one triggered a given
run from the raw file's own lake path (the `metadata` field embeds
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
        """Extract all metadata from the triggering delivery, figure out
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

        affected_dates = asset_metadata.get("affected_dates")
        if not affected_dates:
            raise AirflowFailException(
                "Expected 'affected_dates' in asset metadata but it wasn't present. Check upstream asset events."
            )

        versioning_config = resolve_config_bundle(
            GLOBAL_CONST.VERSIONING_CONFIG, triggering_asset_events, CONST.ASSET, context
        )
        return {
            **{k: v for k, v in asset_metadata.items() if k not in versioning_config},
            "assay": source.key,
            "cleanup_pattern": f"{source.key}_%{file_ts}",
            "signal_prefix": source.signal_prefix,
            "agg_table_name": f"{CONST.PIPELINE_ID}_{source.key}_agg_{file_ts}",
            "geo_table_names": {
                geo: f"{CONST.PIPELINE_ID}_{source.key}_geo_{geo}_{file_ts}" for geo in CONST.GEO_LEVELS
            },
            "long_table_name": f"{CONST.PIPELINE_ID}_{source.key}_long_{file_ts}",
            "affected_dates": affected_dates,
            "today_date": affected_dates[-1],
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
            "affected_dates": config["affected_dates"],
            "age_groups": CONST.AGE_GROUPS,
        },
    )

    @task
    def log_load_rowcount(agg_table_name: str, **context):
        pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
        log_rows(pg_hook, CONST.PIPELINE_ID, agg_table_name, step="aggregated_by_zip")

    log_counts = log_load_rowcount(agg_table_name=config["agg_table_name"])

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
        today_date=config["today_date"],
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

    config >> create_schemas >> [create_long_table, aggregate_by_zip]
    aggregate_by_zip >> log_counts
    [create_long_table, log_counts] >> geomapped >> signals_inserted
    signals_inserted >> versioning_tasks["before"] >> versioning_tasks["after"] >> cleanup


quartz()

if __name__ == "__main__":
    quartz().test()
