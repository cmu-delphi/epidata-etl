"""FluView S3 -> Postgres pipeline.

Fires on the ``fluview/pull`` asset, which carries one CDC zip key per geo
tier. pull, normalize, reconstruct_ny and melt_to_long are one task each,
looping over the ``SHEETS`` registry; then one versioning task group per sheet
writes ``fluview_versioned.{ilinet,resp_lab_clinical,resp_lab_ph}``. See
``README.md`` ("Pipeline DAG") for each step and
``INDICATOR_ANALYSIS_SUMMARY.md`` for the design decisions.
"""

import re
from datetime import datetime
from pathlib import Path

from airflow.exceptions import AirflowFailException
from airflow.sdk import dag, task

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_fluview.utils.constants as CONST
from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.pipeline.task_groups.versioning import make_versioning_tasks
from dags.common.pipeline.utils.helper_functions import (
    drop_temp_tables_by_pattern,
    get_asset_metadata,
    make_create_schema_task,
    print_asset_metadata,
    resolve_config_bundle,
)
from dags.delphi_fluview.utils.fluview_tasks import load_sheets_to_pg


@dag(
    dag_id=CONST.PIPELINE_ID,
    schedule=CONST.PULL_ASSET,
    start_date=datetime(2026, 2, 1),
    render_template_as_native_obj=True,
    catchup=False,
    tags=[GLOBAL_CONST.TAG_REAL_INDICATOR, CONST.PIPELINE_ID, GLOBAL_CONST.TAG_ASSET_CONSUMER],
    params=GLOBAL_CONST.DAG_CONTROL_PARAMS,
    template_searchpath=[
        f"{GLOBAL_CONST.BASE_SQL_PATH}/fluview",
        f"{GLOBAL_CONST.BASE_SQL_PATH}/common",
        f"{GLOBAL_CONST.BASE_SQL_PATH}/common/versioning",
    ],
    max_active_runs=1000,
)
def fluview():
    @task(inlets=[CONST.PULL_ASSET], multiple_outputs=True)
    def resolve_pipeline_config(**context):
        """Read the pull event's zip keys and derive per-sheet table names.

        Returns a flat dict (``raw_<sheet>``, ``norm_<sheet>``, ``long_<sheet>``)
        because nested XComArg indexing is not supported.
        """
        events = context["triggering_asset_events"]
        print_asset_metadata(events, CONST.PULL_ASSET)

        s3_keys = get_asset_metadata(events, CONST.PULL_ASSET).get("s3_keys")
        if not s3_keys:
            raise AirflowFailException(
                "Expected non-empty 's3_keys' on the fluview pull asset. Check upstream asset events."
            )

        # The four zips share one timestamp; parse it from the first key.
        ts_match = re.search(r"(\d{8}T\d{6})", s3_keys[0])
        if ts_match is None:
            raise AirflowFailException(f"Could not parse a timestamp from key: {s3_keys[0]!r}")
        file_ts = ts_match.group(1).lower()
        # The release date is the key's folder (docs/REPORT_TIME.md).
        date_match = re.search(r"/(\d{8})/", s3_keys[0])
        if date_match is None:
            raise AirflowFailException(f"Could not parse a source date from key: {s3_keys[0]!r}")
        report_ts_nominal = date_match.group(1)

        versioning_config = resolve_config_bundle(GLOBAL_CONST.VERSIONING_CONFIG, events, CONST.PULL_ASSET, context)

        config = {
            "file_ts": file_ts,
            "report_ts_nominal": report_ts_nominal,
            "raw_file_name": s3_keys[0],
            "s3_keys": s3_keys,
            "drop_temp_tables": context["params"]["drop_temp_tables"],
            "versioning_config": versioning_config,
        }
        for sheet in CONST.SHEETS:
            config[f"raw_{sheet}"] = f"{sheet}_raw_{file_ts}"
            config[f"norm_{sheet}"] = f"{sheet}_norm_{file_ts}"
            config[f"long_{sheet}"] = f"{sheet}_long_{file_ts}"
        return config

    config = resolve_pipeline_config()
    create_schemas = make_create_schema_task(CONST.PIPELINE_ID)

    @task
    def pull(config: dict):
        # A sheet missing from every zip (old issues have no lab sheets) still
        # gets a header-only raw table, so its versioning runs with zero rows.
        return load_sheets_to_pg(
            s3_keys=config["s3_keys"],
            raw_tables={s: f"{CONST.PIPELINE_ID}.{config[f'raw_{s}']}" for s in CONST.SHEETS},
            s3_bucket=GLOBAL_CONST.AWS_S3_BUCKET,
            aws_conn_id=GLOBAL_CONST.AWS_CONN_ID,
            postgres_conn_id=GLOBAL_CONST.PG_CONN_ID,
        )

    def _run_for_each_sheet(sql_file: str, params_for, context):
        """Render one SQL file once per sheet against Postgres."""
        pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
        for sheet, spec in CONST.SHEETS.items():
            pg_hook.run_template(
                sql=Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/fluview/{sql_file}"),
                params={"source": CONST.PIPELINE_ID, **params_for(sheet, spec)},
                context=context,
            )

    @task
    def normalize(config: dict, **context):
        _run_for_each_sheet(
            "normalize_table.sql",
            lambda s, spec: {
                "from_table_name": config[f"raw_{s}"],
                "to_table_name": config[f"norm_{s}"],
                "value_columns": list(spec["signals"]),
            },
            context,
        )

    # Insert 'ny' rows built from 'nyc' + 'ny_minus_nyc' into each normalized
    # table. See README "reconstruct_ny" for the combine rule.
    @task
    def reconstruct_ny(config: dict, **context):
        _run_for_each_sheet(
            "reconstruct_ny.sql",
            lambda s, spec: {
                "table_name": config[f"norm_{s}"],
                "fill_method": CONST.NY_FILL_METHOD,
                "sum_columns": spec["ny_sum_columns"],
                "rate_columns": spec["ny_rate_columns"],
                "null_columns": spec["ny_null_columns"],
            },
            context,
        )

    # One CREATE TABLE AS per sheet, from the normalized table to the long table.
    @task
    def melt_to_long(config: dict, **context):
        _run_for_each_sheet(
            "melt_to_long.sql",
            lambda s, spec: {
                "from_table_name": config[f"norm_{s}"],
                "to_table_name": config[f"long_{s}"],
                "signals": spec["signals"],
                "all_ages": CONST.ALL_AGES,
            },
            context,
        )

    cleanup = drop_temp_tables_by_pattern(
        CONST.PIPELINE_ID, GLOBAL_CONST.PG_CONN_ID, config["drop_temp_tables"], config["file_ts"]
    )

    pulled = pull(config)
    normed = normalize(config)
    ny = reconstruct_ny(config)
    melted = melt_to_long(config)
    config >> create_schemas >> pulled >> normed >> ny >> melted

    # One versioned table per sheet. The queue keys on (dag_id, version_table_name),
    # so the three tables version independently. See README "Three tables, one DAG".
    for sheet, spec in CONST.SHEETS.items():
        versioning = make_versioning_tasks.override(group_id=f"{sheet}_versioning")(
            PG_CONN_ID=GLOBAL_CONST.PG_CONN_ID,
            DAG_ID=CONST.PIPELINE_ID,
            schema=CONST.VERSIONING_SCHEMA,
            source_table_name=config[f"long_{sheet}"],
            report_ts_nominal=config["report_ts_nominal"],
            raw_file_name=config["raw_file_name"],
            version_table_name=spec["version_table_name"],
            versioning_config=config["versioning_config"],
        )
        melted >> versioning["before"]
        versioning["after"] >> cleanup


fluview()

if __name__ == "__main__":
    fluview().test()
