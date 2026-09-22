"""FluSurv-NET (CDC GRASP) indicator pipeline.

Normalizes the wide, one-row-per-(location, epiweek) CSV produced by
`flusurv_asset` and unpivots its ~28 `rate_*` columns into the long
signal/geo_type/geo_value/fill_method/time_value/value table shape used by
versioning. Unlike nrevss/nhsn, there's no local smoothing step: GRASP already
publishes finished weekly rates (no raw counts to smooth ourselves).
"""

import re
from datetime import datetime
from pathlib import Path

from airflow.sdk import dag, task, task_group
from airflow.sdk.exceptions import AirflowFailException

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_flusurv.utils.constants as CONST
from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.pipeline.operators.s3_postgres_operator import S3ToPostgresOperator
from dags.common.pipeline.task_groups.versioning import make_versioning_tasks
from dags.common.pipeline.utils.helper_functions import (
    drop_temp_tables_by_pattern,
    get_asset_metadata,
    log_rows,
    make_create_schema_task,
    print_asset_metadata,
    resolve_config_bundle,
    run_sql,
)


@dag(
    dag_id=CONST.PIPELINE_ID,
    schedule=CONST.ASSET,
    start_date=datetime(2026, 2, 1),
    render_template_as_native_obj=True,
    catchup=False,
    tags=[GLOBAL_CONST.TAG_REAL_INDICATOR, CONST.PIPELINE_ID, GLOBAL_CONST.TAG_ASSET_CONSUMER],
    template_searchpath=[
        f"{GLOBAL_CONST.BASE_SQL_PATH}/flusurv",
        f"{GLOBAL_CONST.BASE_SQL_PATH}/common",
        f"{GLOBAL_CONST.BASE_SQL_PATH}/common/versioning",
    ],
    max_active_runs=1000,
)
def flusurv():
    @task(inlets=[CONST.ASSET], multiple_outputs=True)
    def resolve_pipeline_config(**context):
        """Extract all metadata from the asset event and compute derived table names."""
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
        # Use the per-file timestamp (not source_date) as the table-name prefix
        # so multiple files sharing a source_date don't collide on table names.
        file_ts = re.search(r"(\d{8}T\d{6})", filename).group(1).lower()

        versioning_config = resolve_config_bundle(
            GLOBAL_CONST.VERSIONING_CONFIG, triggering_asset_events, CONST.ASSET, context
        )
        return {
            **{k: v for k, v in asset_metadata.items() if k not in versioning_config},
            "file_ts": file_ts,
            "pull_table_name": f"{CONST.PIPELINE_ID}_{file_ts}",
            "norm_table_name": f"{CONST.PIPELINE_ID}_norm_{file_ts}",
            "long_table_name": f"{CONST.PIPELINE_ID}_long_{file_ts}",
            "versioning_config": versioning_config,
        }

    config = resolve_pipeline_config()
    create_schemas = make_create_schema_task(CONST.PIPELINE_ID)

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

    pull_flusurv_from_s3 = S3ToPostgresOperator(
        task_id=f"pull_{CONST.PIPELINE_ID}_from_s3",
        s3_bucket=GLOBAL_CONST.AWS_S3_BUCKET,
        s3_key=config["filename"],
        postgres_table_name=f"{CONST.PIPELINE_ID}.{config['pull_table_name']}",
        schema_types=None,
        mode="drop-create",
        postgres_conn_id=GLOBAL_CONST.PG_CONN_ID,
        aws_conn_id=GLOBAL_CONST.AWS_CONN_ID,
        trigger_rule="none_failed_min_one_success",
    )

    normalize_table = run_sql.override(task_id=f"normalize_{CONST.PIPELINE_ID}_table")(
        Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/flusurv/normalize_table.sql"),
        params={
            "source": CONST.PIPELINE_ID,
            "to_table_name": config["norm_table_name"],
            "from_table_name": config["pull_table_name"],
            "columns": CONST.CSV_COLUMNS,
            "state_locations": sorted(CONST.STATE_LOCATIONS),
            "msa_location_codes": CONST.MSA_LOCATION_CODES,
            "nation_location_codes": CONST.NATION_LOCATION_CODES,
            "misc_locations": sorted(CONST.MISC_LOCATIONS),
            "fallback_geo_type": CONST.FALLBACK_GEO_TYPE,
        },
    )

    @task
    def log_load_rowcounts(pull_table_name, norm_table_name, **context):
        """Log row counts for the tables written by the shared `run_sql` tasks above.

        See nrevss_pipeline.py's identically-named task for why this is separate
        from the generic run_sql tasks themselves.
        """
        pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
        log_rows(pg_hook, CONST.PIPELINE_ID, pull_table_name, step="raw_loaded")
        log_rows(pg_hook, CONST.PIPELINE_ID, norm_table_name, step="normalized")

    log_counts = log_load_rowcounts(
        pull_table_name=config["pull_table_name"],
        norm_table_name=config["norm_table_name"],
    )

    @task_group
    def process_signal_tasks():
        pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)

        @task
        def process_signal(signal, long_table_name, **context):
            pg_hook.run_template(
                sql=Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/flusurv/insert_signal.sql"),
                params={
                    "pipeline_id": CONST.PIPELINE_ID,
                    "to_table_name": config["long_table_name"],
                    "from_table_name": config["norm_table_name"],
                    "columns": list(CONST.LONG_TABLE_COLUMNS.keys()),
                    "signal": signal,
                    "unique_cols": CONST.LONG_TABLE_PRIMARY_KEYS,
                },
                context=context,
            )
            # long_table_name is cumulative across every expanded signal
            # instance, so each instance's count reflects the running total
            # after this signal's insert.
            log_rows(pg_hook, CONST.PIPELINE_ID, long_table_name, step=f"long_{signal}")

        process_signal.partial(long_table_name=config["long_table_name"]).expand(signal=list(CONST.EXPECTED_GROUPS))

    process_signals = process_signal_tasks()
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
        CONST.PIPELINE_ID, GLOBAL_CONST.PG_CONN_ID, config["drop_temp_tables"], config["file_ts"]
    )

    config >> create_schemas >> [create_long_table, pull_flusurv_from_s3]
    pull_flusurv_from_s3 >> normalize_table >> log_counts
    [create_long_table, log_counts] >> process_signals
    process_signals >> versioning_tasks["before"] >> versioning_tasks["after"] >> cleanup


flusurv()

if __name__ == "__main__":
    flusurv().test()
