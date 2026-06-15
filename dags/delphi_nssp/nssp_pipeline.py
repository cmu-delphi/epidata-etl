"""indicator pipeline for nssp"""

import re
from datetime import datetime
from pathlib import Path

from airflow.exceptions import AirflowFailException
from airflow.sdk import dag, task

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_nssp.utils.constants as CONST
from dags.common.pipeline.operators.acq_operator import AcquisitionOperator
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
from dags.delphi_nssp.utils.nssp_tasks import make_acq_table, normalize_nssp_table, nssp_geomapping


@dag(
    dag_id=CONST.PIPELINE_ID,
    schedule=CONST.ASSET,
    start_date=datetime(2024, 4, 17),
    render_template_as_native_obj=True,
    catchup=False,
    tags=[GLOBAL_CONST.TAG_REAL_INDICATOR, CONST.PIPELINE_ID, GLOBAL_CONST.TAG_ASSET_CONSUMER],
    template_searchpath=[
        f"{GLOBAL_CONST.BASE_SQL_PATH}/nssp",
        f"{GLOBAL_CONST.BASE_SQL_PATH}/common",
        f"{GLOBAL_CONST.BASE_SQL_PATH}/common/versioning",
        f"{GLOBAL_CONST.BASE_SQL_PATH}/common/geomap",
    ],
    max_active_runs=1000,
)
def nssp():
    @task(inlets=[CONST.ASSET], multiple_outputs=True)
    def resolve_pipeline_config(**context):
        """Extract all metadata from the asset event and compute derived table names."""
        triggering_asset_events = context["triggering_asset_events"]
        print_asset_metadata(triggering_asset_events, CONST.ASSET)
        asset_metadata = get_asset_metadata(triggering_asset_events, CONST.ASSET)

        table_prefix = asset_metadata.get("metadata", None)
        if table_prefix is None:
            raise AirflowFailException(
                "Expected 'metadata' field in asset metadata to determine table prefix, but it wasn't present. Check upstream asset events."
            )
        if table_prefix not in CONST.VALID_PREFIXES:
            raise AirflowFailException(f"{table_prefix} isn't one of the allowed prefixes: {CONST.VALID_PREFIXES}")
        if table_prefix == CONST.GITHUB_PREFIX:
            acq_source = "nssp_github"
        elif table_prefix == CONST.SOCRATA_PREFIX:
            acq_source = "nssp"
        else:
            acq_source = f"nssp_{table_prefix}"

        overwrite_flag = asset_metadata.get("overwrite_flag", False) or CONST.RUNTIME_ENVIRONMENT in [
            "local",
            "development",
        ]
        source_date = asset_metadata.get("source_date", None)
        if source_date is None:
            raise ValueError(
                "Expected 'source_date' field in asset metadata, but it wasn't present. Check upstream asset events."
            )
        file_ts = re.search(r"(\d{8}T\d{6})", asset_metadata["filename"]).group(1).lower()

        versioning_config = resolve_config_bundle(
            GLOBAL_CONST.VERSIONING_CONFIG, triggering_asset_events, CONST.ASSET, context
        )
        return {
            **{k: v for k, v in asset_metadata.items() if k not in versioning_config},
            "file_ts": file_ts,
            "table_prefix": table_prefix,
            "load_table_name": f"{table_prefix}_{file_ts}",
            "normalized_table_name": f"{table_prefix}_normalized_{file_ts}",
            "long_table_name": f"{table_prefix}_{CONST.LONG_TABLE_NAME}_{file_ts}",
            # Cleanup must be scoped to this run's prefix: github and socrata
            # files can share file_ts, so a bare file_ts pattern would drop the
            # sibling run's tables mid-flight. `%` is a LIKE wildcard.
            "temp_table_pattern": f"{table_prefix}%{file_ts}",
            "acq_source_name": acq_source,
            "overwrite_flag": overwrite_flag,
            "overwrite_mode": "drop-create" if overwrite_flag else "create",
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
            "overwrite": config["overwrite_flag"],
        },
    )

    pull_nssp_from_s3 = S3ToPostgresOperator(
        task_id=f"pull_{CONST.PIPELINE_ID}_from_s3",
        aws_conn_id=GLOBAL_CONST.AWS_CONN_ID,
        postgres_conn_id=GLOBAL_CONST.PG_CONN_ID,
        s3_bucket=GLOBAL_CONST.AWS_S3_BUCKET,
        s3_key=config["filename"],
        postgres_table_name=f"{CONST.PIPELINE_ID}.{config['load_table_name']}",
        schema_types=None,
        mode=config["overwrite_mode"],
        trigger_rule="none_failed_min_one_success",
    )

    normalize_load_table = normalize_nssp_table(
        config["file_ts"], config["table_prefix"], config["normalized_table_name"]
    )
    crosswalk_table_name = resolve_crosswalk_table_task(version_id=CONST.CROSSWALK_VERSION)
    geomapping_task = nssp_geomapping(
        file_ts=config["file_ts"],
        load_table_prefix=config["table_prefix"],
        crosswalk_table_name=crosswalk_table_name,
        value_col="value",
    )

    acq_table = make_acq_table(config["table_prefix"], config["file_ts"], value_col="value")

    acquisition_task = AcquisitionOperator(
        postgres_conn_id=GLOBAL_CONST.PG_CONN_ID,
        ssh_conn_id=GLOBAL_CONST.ACQUISITION_CONN_ID,
        cronicle_conn_id=GLOBAL_CONST.CRONICLE_CONN_ID,
        time_type=CONST.LEGACY_ACQ_TIME_TYPE,
        issue_date=config["source_date"],
        source=config["acq_source_name"],
        load_table=acq_table,
        skip_flag=config["skip_acquisition"],
    )

    # 1. Create long table of all the data: signal, week_end, geo_value, fill_method, value. (done above)
    # 2. Setup versioning tables and triggers.
    # 3. Load everything from the single table into the versioned table.
    versioning_tasks = make_versioning_tasks(
        GLOBAL_CONST.PG_CONN_ID,
        CONST.PIPELINE_ID,
        schema=CONST.VERSIONING_SCHEMA,
        source_table_name=config["long_table_name"],
        report_ts_nominal=config["source_date"],
        raw_file_name=config["filename"],
        versioning_config=config["versioning_config"],
    )

    _cleanup = drop_temp_tables_by_pattern(
        CONST.PIPELINE_ID, GLOBAL_CONST.PG_CONN_ID, config["drop_temp_tables"], config["temp_table_pattern"]
    )

    (
        config
        >> create_schemas
        >> _create_long_table
        >> pull_nssp_from_s3
        >> normalize_load_table
        >> geomapping_task
        >> [versioning_tasks["before"], acq_table]
    )

    acq_table >> acquisition_task
    versioning_tasks["after"] >> _cleanup
    acquisition_task >> _cleanup


nssp()

if __name__ == "__main__":
    nssp().test()
