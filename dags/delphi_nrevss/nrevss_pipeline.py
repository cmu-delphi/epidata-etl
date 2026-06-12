"""NREVSS socrata indicator pipeline."""

import re
from datetime import datetime
from pathlib import Path

from airflow.exceptions import AirflowFailException
from airflow.sdk import dag, task, task_group

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_nrevss.utils.constants as CONST
from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.pipeline.operators.s3_postgres_operator import S3ToPostgresOperator
from dags.common.pipeline.task_groups.versioning import make_versioning_tasks
from dags.common.pipeline.utils.helper_functions import (
    drop_temp_tables_by_pattern,
    get_asset_metadata,
    make_create_schema_task,
    print_asset_metadata,
    resolve_config_bundle,
    resolve_ma_params,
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
        f"{GLOBAL_CONST.BASE_SQL_PATH}/nrevss",
        f"{GLOBAL_CONST.BASE_SQL_PATH}/common",
        f"{GLOBAL_CONST.BASE_SQL_PATH}/common/versioning",
    ],
    max_active_runs=1000,
)
def nrevss():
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

        overwrite_flag = asset_metadata.get("overwrite_flag", False) or CONST.RUNTIME_ENVIRONMENT in [
            "local",
            "development",
        ]

        versioning_config = resolve_config_bundle(
            GLOBAL_CONST.VERSIONING_CONFIG, triggering_asset_events, CONST.ASSET, context
        )
        return {
            **{k: v for k, v in asset_metadata.items() if k not in versioning_config},
            "file_ts": file_ts,
            "overwrite_flag": overwrite_flag,
            "overwrite_mode": "drop-create" if overwrite_flag else "create",
            "pull_table_name": f"{CONST.PIPELINE_ID}_{file_ts}",
            "norm_table_name": f"{CONST.PIPELINE_ID}_norm_{file_ts}",
            "long_table_name": f"{CONST.PIPELINE_ID}_long_{file_ts}",
            "wma_table_name": f"{CONST.PIPELINE_ID}_3wav_{file_ts}",
            "processed_table_name": f"{CONST.PIPELINE_ID}_processed_{file_ts}",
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
            "overwrite": config["overwrite_flag"],
            "primary_keys": CONST.LONG_TABLE_PRIMARY_KEYS,
        },
    )

    pull_nrevss_from_s3 = S3ToPostgresOperator(
        task_id=f"pull_{CONST.PIPELINE_ID}_from_s3",
        s3_bucket=GLOBAL_CONST.AWS_S3_BUCKET,
        s3_key=config["filename"],
        postgres_table_name=f"{CONST.PIPELINE_ID}.{config['pull_table_name']}",
        schema_types=None,
        mode=config["overwrite_mode"],
        postgres_conn_id=GLOBAL_CONST.PG_CONN_ID,
        aws_conn_id=GLOBAL_CONST.AWS_CONN_ID,
        trigger_rule="none_failed_min_one_success",
    )

    normalize_table = run_sql.override(task_id=f"normalize_{CONST.PIPELINE_ID}_table")(
        Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/nrevss/normalize_table.sql"),
        params={
            "source": CONST.PIPELINE_ID,
            "to_table_name": config["norm_table_name"],
            "from_table_name": config["pull_table_name"],
            "columns": CONST.CSV_COLUMNS,
            "signal_columns": list(CONST.SIGNAL_COLUMNS.keys()),
            "time_column": CONST.DATE_COLUMN_NAME,
        },
    )

    @task_group
    def calculate_3wma_positive():
        smoothed_col = "positive_tests_3wav"
        generate_3wma = run_sql.override(task_id=f"calculate_3_week_positive_{CONST.PIPELINE_ID}_table")(
            Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/common/calculate_moving_avg.sql"),
            params={
                "source": CONST.PIPELINE_ID,
                "to_table_name": config["wma_table_name"],
                "from_table_name": config["norm_table_name"],
                "smoothed_col": smoothed_col,
                "signal_col": "Detections",
                "time_column": CONST.DATE_COLUMN_NAME,
                "extra_partition_cols": ["pathogen"],
            }
            | resolve_ma_params(
                source_date_format="day",
                window_size=3,
                source_reporting_cadence="week",
            ),
        )
        join_results = run_sql.override(task_id="join_results")(
            f"""
                create table {CONST.PIPELINE_ID}.{config["processed_table_name"]} as
                select source.*, _3wma.{smoothed_col} from {CONST.PIPELINE_ID}.{config["norm_table_name"]} source
                left join {CONST.PIPELINE_ID}.{config["wma_table_name"]} _3wma
                on source.geo_value = _3wma.geo_value and source.time_value = _3wma.time_value
                and source.pathogen = _3wma.pathogen
            """,
            params={},
        )
        generate_3wma >> join_results

    calculate_3wma = calculate_3wma_positive()

    @task_group
    def process_signal_tasks():
        pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)

        @task
        def process_signal(signal, **context):
            pg_hook.run_template(
                sql=Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/nrevss/insert_signal.sql"),
                params={
                    "pipeline_id": CONST.PIPELINE_ID,
                    "to_table_name": config["long_table_name"],
                    "from_table_name": config["processed_table_name"],
                    "columns": list(CONST.LONG_TABLE_COLUMNS.keys()),
                    "signal": f"{signal}",
                    "signal_aliases": CONST.SIGNAL_COLUMNS,
                    "pathogen_aliases": CONST.PATHOGEN_ALIASES,
                    "unique_cols": CONST.LONG_TABLE_PRIMARY_KEYS,
                },
                context=context,
            )

        process_signal.expand(signal=list(CONST.SIGNAL_COLUMNS.keys()))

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

    config >> create_schemas >> [create_long_table, pull_nrevss_from_s3]
    pull_nrevss_from_s3 >> normalize_table >> calculate_3wma
    [create_long_table, calculate_3wma] >> process_signals
    process_signals >> versioning_tasks["before"] >> versioning_tasks["after"] >> cleanup


nrevss()
