"""indicator pipeline for sleepcycle.

Consumes the sleepcycle datalake asset (county-grain CSV in S3, produced by
sleepcycle_asset.py from BigQuery) and runs:

    load raw -> normalize (long) -> DP noise (county) -> geomap (->state)
        -> smooth -> post-process to percent
        -> insert into versioning table

Modeled on delphi_nssp. The one step
that is unique to sleepcycle is the differential-privacy noise applied to
county-level measures before geomapping -- see common/pipeline/utils/dp_noise.py and docs/DIFFERENTIAL_PRIVACY.md.
"""

import re
from datetime import datetime
from pathlib import Path

from airflow.sdk import dag, task
from airflow.sdk.exceptions import AirflowFailException

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_sleepcycle.utils.constants as CONST
from dags.common.pipeline.operators.s3_postgres_operator import S3ToPostgresOperator
from dags.common.pipeline.task_groups.versioning import make_versioning_tasks
from dags.common.pipeline.utils.crosswalk import resolve_crosswalk_table_task
from dags.common.pipeline.utils.helper_functions import (
    drop_temp_tables_by_pattern,
    get_asset_metadata,
    make_create_schema_task,
    print_asset_metadata,
    resolve_config_bundle,
    run_sql,
)
from dags.delphi_sleepcycle.utils.sleepcycle_tasks import (
    dp_noise_sleepcycle_table,
    normalize_sleepcycle_table,
    postprocess_sleepcycle_to_long,
    sleepcycle_geomapping,
    smooth_sleepcycle_counts,
)


@dag(
    dag_id=CONST.PIPELINE_ID,
    schedule=CONST.ASSET,
    start_date=datetime(2024, 9, 13),
    render_template_as_native_obj=True,
    catchup=False,
    tags=[GLOBAL_CONST.TAG_REAL_INDICATOR, CONST.PIPELINE_ID, GLOBAL_CONST.TAG_ASSET_CONSUMER],
    template_searchpath=[
        f"{GLOBAL_CONST.BASE_SQL_PATH}/sleepcycle",
        f"{GLOBAL_CONST.BASE_SQL_PATH}/common",
        f"{GLOBAL_CONST.BASE_SQL_PATH}/common/versioning",
        f"{GLOBAL_CONST.BASE_SQL_PATH}/common/geomap",
    ],
    max_active_runs=1000,
)
def sleepcycle():
    @task(inlets=[CONST.ASSET], multiple_outputs=True)
    def resolve_pipeline_config(**context):
        """Extract metadata from the asset event and compute derived table names."""
        triggering_asset_events = context["triggering_asset_events"]
        print_asset_metadata(triggering_asset_events, CONST.ASSET)
        asset_metadata = get_asset_metadata(triggering_asset_events, CONST.ASSET)

        # The asset writes a single county CSV; there is no main/prelim split, so
        # the table prefix is just the pipeline id.
        table_prefix = CONST.PIPELINE_ID

        source_date = asset_metadata.get("source_date", None)
        if source_date is None:
            raise AirflowFailException("Expected 'source_date' in asset metadata. Check upstream asset events.")
        file_ts = re.search(r"(\d{8}T\d{6})", asset_metadata["filename"]).group(1).lower()
        # Full-timestamp report_ts_nominal, matching what the asset producers
        # enqueue: the FIFO gate's strict < needs same-date files to differ, and
        # is_latest in ingest-setup.sql needs them ordered. Its ::date anchors
        # the normalize and versioning time windows, so both get the same value.
        report_ts_nominal = datetime.strptime(file_ts, "%Y%m%dt%H%M%S").isoformat(sep=" ")

        versioning_config = resolve_config_bundle(
            GLOBAL_CONST.VERSIONING_CONFIG, triggering_asset_events, CONST.ASSET, context
        )
        # ensure_dag_params writes an explicit null for any DAG param missing from
        # the asset run's param snapshot, and resolve_config_bundle only falls back
        # to its default when the key is ABSENT -- so a present-but-null arrives
        # here as None. Happens whenever an asset run predates a param being added
        # (e.g. a run that straddles a deploy). Coalesce to this source's default.
        if versioning_config.get("time_window_days") is None:
            versioning_config["time_window_days"] = CONST.TIME_WINDOW_DAYS
        return {
            **{k: v for k, v in asset_metadata.items() if k not in versioning_config},
            # Surfaced top-level on purpose: `config` is a multiple_outputs XComArg,
            # and XComArg.__getitem__ REPLACES the key instead of nesting, so
            # config["versioning_config"]["time_window_days"] silently resolves to
            # None (it looks up a top-level XCom named "time_window_days").
            "time_window_days": versioning_config["time_window_days"],
            "file_ts": file_ts,
            "report_ts_nominal": report_ts_nominal,
            "table_prefix": table_prefix,
            "load_table_name": f"{table_prefix}_{file_ts}",
            "normalized_table_name": f"{table_prefix}_normalized_{file_ts}",
            "long_table_name": f"{table_prefix}_{CONST.LONG_TABLE_NAME}_{file_ts}",
            "versioning_config": versioning_config,
        }

    config = resolve_pipeline_config()
    create_schemas = make_create_schema_task(CONST.PIPELINE_ID)

    _create_long_table = run_sql.override(task_id="create_long_table")(
        Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/common/create_and_overwrite_tables.sql"),
        params={
            "source": CONST.PIPELINE_ID,
            "table_name": config["long_table_name"],
            "columns": CONST.LONG_TABLE_COLUMN_TYPES,
            "primary_keys": CONST.LONG_TABLE_PRIMARY_KEYS,
            "overwrite": True,
        },
    )

    pull_from_s3 = S3ToPostgresOperator(
        task_id=f"pull_{CONST.PIPELINE_ID}_from_s3",
        aws_conn_id=GLOBAL_CONST.AWS_CONN_ID,
        postgres_conn_id=GLOBAL_CONST.PG_CONN_ID,
        s3_bucket=GLOBAL_CONST.AWS_S3_BUCKET,
        s3_key=config["filename"],
        postgres_table_name=f"{CONST.PIPELINE_ID}.{config['load_table_name']}",
        schema_types=None,
        mode="drop-create",
        trigger_rule="none_failed_min_one_success",
    )

    normalize = normalize_sleepcycle_table(
        config["file_ts"],
        config["table_prefix"],
        config["normalized_table_name"],
        report_ts_nominal=config["report_ts_nominal"],
        # Same value versioning uses for its previous-version scan, so the rows
        # normalize emits can never fall outside the window versioning compares
        # against (see TIME_WINDOW_DAYS).
        time_window_days=config["time_window_days"],
    )
    dp_noise = dp_noise_sleepcycle_table(config["file_ts"], config["table_prefix"])
    crosswalk_table_name = resolve_crosswalk_table_task(version_id=CONST.CROSSWALK_VERSION)
    geomapping = sleepcycle_geomapping(
        file_ts=config["file_ts"],
        load_table_prefix=config["table_prefix"],
        crosswalk_table_name=crosswalk_table_name,
    )
    smoothing = smooth_sleepcycle_counts(config["file_ts"], config["table_prefix"])
    postprocess = postprocess_sleepcycle_to_long(config["file_ts"], config["table_prefix"])

    versioning_tasks = make_versioning_tasks(
        GLOBAL_CONST.PG_CONN_ID,
        CONST.PIPELINE_ID,
        schema=CONST.VERSIONING_SCHEMA,
        source_table_name=config["long_table_name"],
        report_ts_nominal=config["report_ts_nominal"],
        raw_file_name=config["filename"],
        versioning_config=config["versioning_config"],
        version_table_name="main",  # Single versioning table.
    )

    _cleanup = drop_temp_tables_by_pattern(
        CONST.PIPELINE_ID, GLOBAL_CONST.PG_CONN_ID, config["drop_temp_tables"], config["file_ts"]
    )

    (
        config
        >> create_schemas
        >> _create_long_table
        >> pull_from_s3
        >> normalize
        >> dp_noise
        >> geomapping
        >> smoothing
        >> postprocess
        >> versioning_tasks["before"]
    )
    versioning_tasks["after"] >> _cleanup


sleepcycle()

if __name__ == "__main__":
    sleepcycle().test()
