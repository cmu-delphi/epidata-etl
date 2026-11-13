"""NWSS wastewater viral activity level (WVAL) pipeline."""

import re
from datetime import datetime
from pathlib import Path

from airflow.sdk import dag, task
from airflow.sdk.exceptions import AirflowFailException

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_nwss_wval.utils.constants as CONST
from dags.common.core.queue_ts import nominal_ts_from_key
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
from dags.delphi_nwss_wval.utils.nwss_wval_tasks import nwss_wval_geomapping, validate_sewershed_coverage


@dag(
    dag_id=CONST.PIPELINE_ID,
    schedule=CONST.ASSET,
    start_date=datetime(2026, 10, 1),
    catchup=False,
    tags=[GLOBAL_CONST.TAG_REAL_INDICATOR, CONST.PIPELINE_ID, GLOBAL_CONST.TAG_ASSET_CONSUMER],
    template_searchpath=[
        f"{GLOBAL_CONST.BASE_SQL_PATH}/nwss_wval",
        f"{GLOBAL_CONST.BASE_SQL_PATH}/common",
    ],
    max_active_runs=1000,
)
def nwss_wval():
    @task(inlets=[CONST.ASSET], multiple_outputs=True)
    def resolve_pipeline_config(**context):
        """Extract all metadata from the asset event and compute derived table names."""
        triggering_asset_events = context["triggering_asset_events"]
        print_asset_metadata(triggering_asset_events, CONST.ASSET)
        asset_metadata = get_asset_metadata(triggering_asset_events, CONST.ASSET)

        source_date = asset_metadata.get("source_date", None)
        if source_date is None:
            raise ValueError(
                "Expected 'source_date' field in asset metadata, but it wasn't present. Check upstream asset events."
            )

        versioning_config = resolve_config_bundle(
            GLOBAL_CONST.VERSIONING_CONFIG, triggering_asset_events, CONST.ASSET, context
        )
        file_ts = re.search(r"(\d{8}T\d{6})", asset_metadata["filename"]).group(1).lower()
        return {
            **{k: v for k, v in asset_metadata.items() if k not in versioning_config},
            "file_ts": file_ts,
            "report_ts_nominal": nominal_ts_from_key(asset_metadata["filename"]),
            "pull_table_name": f"{CONST.S3_METADATA_PREFIX}_{file_ts}",
            "long_table_name": f"{CONST.S3_METADATA_PREFIX}_long_{file_ts}",
            "aux_table_name": f"{CONST.S3_METADATA_PREFIX}_aux_{file_ts}",
            "sewershed_crosswalk_name": f"{CONST.S3_METADATA_PREFIX}_sewershed_crosswalk_{file_ts}",
            "caps_table_name": f"{CONST.S3_METADATA_PREFIX}_caps_{file_ts}",
            "clipped_table_name": f"{CONST.S3_METADATA_PREFIX}_clipped_{file_ts}",
            "piece_table_name": f"{CONST.S3_METADATA_PREFIX}_msa_state_{file_ts}",
            "staging_table_name": f"{CONST.S3_METADATA_PREFIX}_geomap_staging_{file_ts}",
            "versioning_config": versioning_config,
        }

    config = resolve_pipeline_config()

    create_schemas = make_create_schema_task(CONST.PIPELINE_ID)

    pull_wval_from_s3 = S3ToPostgresOperator(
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

    create_long_table = run_sql.override(task_id="create_long_table")(
        postgres_conn_id=GLOBAL_CONST.PG_CONN_ID,
        sql=Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/common/create_and_overwrite_tables.sql"),
        params={
            "source": CONST.PIPELINE_ID,
            "table_name": config["long_table_name"],
            "columns": CONST.LONG_TABLE_COLUMNS,
            "overwrite": True,
            "primary_keys": CONST.LONG_TABLE_PK,
        },
    )

    create_aux_table = run_sql.override(task_id="create_aux_table")(
        postgres_conn_id=GLOBAL_CONST.PG_CONN_ID,
        sql=Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/common/create_and_overwrite_tables.sql"),
        params={
            "source": CONST.PIPELINE_ID,
            "table_name": config["aux_table_name"],
            "columns": CONST.AUX_DATA_COLUMNS,
            "overwrite": True,
            "primary_keys": CONST.AUX_DATA_PK,
        },
    )

    @task(pool="postgres_pool")
    def parse_wval_table(from_table_name, to_table_name, **context):
        pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
        pg_hook.run_template(
            sql=Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/nwss_wval/parse_wval_table.sql"),
            params={
                "pipeline_id": CONST.PIPELINE_ID,
                "to_table_name": to_table_name,
                "from_table_name": from_table_name,
                "geo_type": CONST.GEO_TYPE,
                "site_id_prefix": CONST.SITE_ID_PREFIX,
                "pathogen_signal_map": CONST.PATHOGEN_SIGNAL_MAP,
            },
            context=context,
        )
        log_rows(pg_hook, CONST.PIPELINE_ID, from_table_name, step="raw_loaded")
        log_rows(pg_hook, CONST.PIPELINE_ID, to_table_name, step="long")

    parse_table = parse_wval_table(config["pull_table_name"], config["long_table_name"])

    @task(pool="postgres_pool")
    def parse_aux_data(from_table_name, to_table_name, **context):
        pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
        pg_hook.run_template(
            sql=Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/nwss_wval/parse_aux_data.sql"),
            params={
                "pipeline_id": CONST.PIPELINE_ID,
                "to_table_name": to_table_name,
                "from_table_name": from_table_name,
                "site_id_prefix": CONST.SITE_ID_PREFIX,
                "pathogen_signal_map": CONST.PATHOGEN_SIGNAL_MAP,
            },
            context=context,
        )
        log_rows(pg_hook, CONST.PIPELINE_ID, to_table_name, step="aux_data")

    parse_aux = parse_aux_data(config["pull_table_name"], config["aux_table_name"])

    @task
    def validate_raw_data(pull_table_name):
        """Fail if the feed has a pathogen_target with no signal mapping.

        parse_wval_table drops such rows, so a new pathogen is absent from the
        outputs until PATHOGEN_SIGNAL_MAP in constants.py is updated.
        """
        pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
        present = {
            row[0]
            for row in pg_hook.get_records(
                f"SELECT DISTINCT pathogen_target FROM {CONST.PIPELINE_ID}.{pull_table_name}"
            )
        }
        unknown = present - CONST.PATHOGEN_SIGNAL_MAP.keys()
        if unknown:
            raise AirflowFailException(
                f"Unknown pathogen_target values with no signal mapping: {sorted(unknown)}. "
                "Add them to PATHOGEN_SIGNAL_MAP in constants.py."
            )

    data_validation = validate_raw_data(config["pull_table_name"])

    crosswalk_table_name = resolve_crosswalk_table_task(version_id=CONST.CROSSWALK_VERSION)

    geomapping = nwss_wval_geomapping(
        long_table_name=config["long_table_name"],
        aux_table_name=config["aux_table_name"],
        sewershed_crosswalk_name=config["sewershed_crosswalk_name"],
        caps_table_name=config["caps_table_name"],
        clipped_table_name=config["clipped_table_name"],
        piece_table_name=config["piece_table_name"],
        staging_table_name=config["staging_table_name"],
        crosswalk_table_name=crosswalk_table_name,
    )

    coverage_validation = validate_sewershed_coverage(
        aux_table_name=config["aux_table_name"],
        sewershed_crosswalk_name=config["sewershed_crosswalk_name"],
        crosswalk_table_name=crosswalk_table_name,
    )

    versioning_tasks = make_versioning_tasks.override(group_id="signal_versioning")(
        GLOBAL_CONST.PG_CONN_ID,
        CONST.PIPELINE_ID,
        schema=CONST.VERSIONING_SCHEMA,
        source_table_name=config["long_table_name"],
        report_ts_nominal=config["report_ts_nominal"],
        raw_file_name=config["filename"],
        version_table_name="main",
        versioning_config=config["versioning_config"],
    )

    aux_data_versioning_tasks = make_versioning_tasks.override(group_id="aux_data_versioning")(
        GLOBAL_CONST.PG_CONN_ID,
        CONST.PIPELINE_ID,
        schema=CONST.AUX_DATA_VERSIONING_SCHEMA,
        source_table_name=config["aux_table_name"],
        report_ts_nominal=config["report_ts_nominal"],
        raw_file_name=config["filename"],
        version_table_name="aux_data",
        versioning_config=config["versioning_config"],
    )

    cleanup = drop_temp_tables_by_pattern(
        CONST.PIPELINE_ID, GLOBAL_CONST.PG_CONN_ID, config["drop_temp_tables"], config["file_ts"]
    )

    config >> create_schemas >> [pull_wval_from_s3, create_long_table] >> parse_table
    create_schemas >> create_aux_table
    [pull_wval_from_s3, create_aux_table] >> parse_aux
    pull_wval_from_s3 >> data_validation
    [parse_table, parse_aux] >> geomapping >> versioning_tasks["before"]
    parse_aux >> aux_data_versioning_tasks["before"]
    geomapping >> coverage_validation
    # The validator reads the run's crosswalk pairs table, so it must finish before cleanup drops it.
    [
        versioning_tasks["after"],
        aux_data_versioning_tasks["after"],
        coverage_validation,
        data_validation,
    ] >> cleanup


nwss_wval()

if __name__ == "__main__":
    nwss_wval().test()
