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

import re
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
        },
    )

    aggregate_by_zip = run_sql.override(task_id="aggregate_by_zip")(
        Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/quartz/aggregate_by_zip.sql"),
        params={
            "source": CONST.PIPELINE_ID,
            "to_table_name": config["agg_table_name"],
            "from_table_name": config["norm_table_name"],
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

    config >> create_schemas >> [create_long_table, pull_quartz_from_s3]
    pull_quartz_from_s3 >> normalize_table >> aggregate_by_zip >> log_counts
    [create_long_table, log_counts] >> geomapped >> signals_inserted
    signals_inserted >> versioning_tasks["before"] >> versioning_tasks["after"] >> cleanup


quartz()

if __name__ == "__main__":
    quartz().test()
