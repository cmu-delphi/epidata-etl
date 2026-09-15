"""Quartz Instrument antigen test indicator pipeline (covid + flu, shared).

Geomaps a (zip, day, age_group) counts delivery to nation/hhs/state/county,
then computes both the Jeffreys-corrected raw percent-positive and a
7-day-pooled (with parent-state borrowing at county level) smoothed
percent-positive -- all ported from covidcast-indicators' `quartz_covidtest`
package. See INDICATOR_ANALYSIS_SUMMARY.md for the full design, and
docs/raw_accumulation_proposal.md for why this DAG is deliberately simple.

That's worth a word up front, since it's a deliberate change from how this
DAG used to work. This pipeline does NOT touch Quartz's raw per-test-record
export at all anymore -- it ingests an already-aggregated delivery produced
by `quartz_asset.py`, exactly the way it would ingest any other vendor's
file: one file, one nominal date (the delivery's own drop time), geomap,
compute signals, version normally. `quartz_asset.py`'s docstring has the
full reasoning for why that split exists; the short version is that Quartz's
raw feed isn't a finished aggregate the way most vendors' deliveries are (a
TestDate's true count can arrive split across several drops, stragglers
observed up to 90 days late), so something has to own turning the raw pile
into a "here's today's delivery" file the way a vendor normally would --
that's `quartz_asset.py`'s job, not this pipeline's.

One dag_id (`CONST.PIPELINE_ID` = "quartz") serves both assays -- both
assays' asset-ingestion DAGs (`quartz_asset.py`) feed the same `CONST.ASSET`,
and `resolve_pipeline_config` below figures out which one triggered a given
run from the delivery filename's `metadata` field (the `agg_lake_prefix`
`quartz_asset.py` embeds), the same dispatch shape used by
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

        # `metadata` is the delivery-filename prefix quartz_asset.py's
        # export_and_emit embeds (e.g. "covidagg"/"fluagg") -- same
        # S3FileMetadata field nssp_pipeline.py dispatches on.
        source_key = asset_metadata.get("metadata")
        if source_key not in CONST.SOURCES_BY_AGG_LAKE_PREFIX:
            raise AirflowFailException(
                f"Unrecognized quartz delivery source {source_key!r} (from filename {filename!r}); "
                f"expected one of {sorted(CONST.SOURCES_BY_AGG_LAKE_PREFIX)}."
            )
        source = CONST.SOURCES_BY_AGG_LAKE_PREFIX[source_key]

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

    # An ordinary vendor-delivery pull now -- quartz_asset.py already did the
    # accumulate/re-aggregate work, so this is exactly what pull_*_from_s3
    # looks like for any other source in this repo.
    pull_delivery_from_s3 = S3ToPostgresOperator(
        task_id="pull_delivery_from_s3",
        s3_bucket=GLOBAL_CONST.AWS_S3_BUCKET,
        s3_key=config["filename"],
        postgres_table_name=f"{CONST.PIPELINE_ID}.{config['agg_table_name']}",
        schema_types=CONST.AGG_DELIVERY_COLUMNS,
        mode="drop-create",
        postgres_conn_id=GLOBAL_CONST.PG_CONN_ID,
        aws_conn_id=GLOBAL_CONST.AWS_CONN_ID,
    )

    @task
    def get_today_date(agg_table_name: str, **context) -> str:
        """The latest time_value in this delivery.

        A delivery can still span more than one date (quartz_asset.py
        re-derives every date a drop touched, not just one), but the
        smoothed signal stays restricted to a single date per run -- see
        insert_all_signals' today_date docstring for why (a separate,
        already-flagged issue: its history window is anchored to
        MIN(today_counts.time_value), which breaks if today_counts spans
        several disjoint dates at once).
        """
        pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
        row = pg_hook.get_first(f"SELECT MAX(time_value) FROM {CONST.PIPELINE_ID}.{agg_table_name}")
        if row is None or row[0] is None:
            raise AirflowFailException(f"{agg_table_name} has no time_value rows; nothing to compute signals for.")
        return row[0].isoformat()

    today_date = get_today_date(agg_table_name=config["agg_table_name"])

    @task
    def log_load_rowcount(agg_table_name: str, **context):
        pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
        log_rows(pg_hook, CONST.PIPELINE_ID, agg_table_name, step="delivery_loaded")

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
        today_date=today_date,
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

    config >> create_schemas >> [create_long_table, pull_delivery_from_s3]
    pull_delivery_from_s3 >> today_date >> log_counts
    [create_long_table, log_counts] >> geomapped >> signals_inserted
    signals_inserted >> versioning_tasks["before"] >> versioning_tasks["after"] >> cleanup


quartz()

if __name__ == "__main__":
    quartz().test()
