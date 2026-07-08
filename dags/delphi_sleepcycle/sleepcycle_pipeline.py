
"""indicator pipeline for sleepcycle.

Consumes the sleepcycle datalake asset (county-grain CSV in S3, produced by
sleepcycle_asset.py from BigQuery) and runs:

    load raw -> normalize (long) -> DP noise (county) -> geomap (->state)
        -> insert into versioning table

Modeled on delphi_nssp. The one step
that is unique to sleepcycle is the differential-privacy noise applied to
county-level measures before geomapping -- see common/pipeline/utils/dp_noise.py and docs/DIFFERENTIAL_PRIVACY.md.
"""

import re
from datetime import datetime
from pathlib import Path

from airflow.exceptions import AirflowFailException
from airflow.sdk import dag, task

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_sleepcycle.utils.constants as CONST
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
from dags.delphi_sleepcycle.utils.sleepcycle_tasks import (
    dp_noise_sleepcycle_table,
    make_acq_table,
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

        overwrite_flag = asset_metadata.get("overwrite_flag", False) or CONST.RUNTIME_ENVIRONMENT in [
            "local",
            "development",
        ]
        source_date = asset_metadata.get("source_date", None)
        if source_date is None:
            raise AirflowFailException("Expected 'source_date' in asset metadata. Check upstream asset events.")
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
            "acq_source_name": CONST.PIPELINE_ID,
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

    pull_from_s3 = S3ToPostgresOperator(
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

    normalize = normalize_sleepcycle_table(config["file_ts"], config["table_prefix"], config["normalized_table_name"])
    dp_noise = dp_noise_sleepcycle_table(config["file_ts"], config["table_prefix"])
    crosswalk_table_name = resolve_crosswalk_table_task(version_id=CONST.CROSSWALK_VERSION)
    geomapping = sleepcycle_geomapping(
        file_ts=config["file_ts"],
        load_table_prefix=config["table_prefix"],
        crosswalk_table_name=crosswalk_table_name,
    )
    smoothing = smooth_sleepcycle_counts(config["file_ts"], config["table_prefix"])
    postprocess = postprocess_sleepcycle_to_long(config["file_ts"], config["table_prefix"])

    acq_table = make_acq_table(config["table_prefix"], config["file_ts"])
    acquisition_task = AcquisitionOperator(
        postgres_conn_id=GLOBAL_CONST.PG_CONN_ID,
        ssh_conn_id=GLOBAL_CONST.ACQUISITION_CONN_ID,
        cronicle_conn_id=GLOBAL_CONST.CRONICLE_CONN_ID,
        time_type="day",
        issue_date=config["source_date"],
        source=config["acq_source_name"],
        load_table=acq_table,
        skip_flag=config["skip_acquisition"],
    )

    versioning_tasks = make_versioning_tasks(
        GLOBAL_CONST.PG_CONN_ID,
        CONST.PIPELINE_ID,
        schema=CONST.VERSIONING_SCHEMA,
        source_table_name=config["long_table_name"],
        report_ts_nominal=config["source_date"],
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
        >> [versioning_tasks["before"], acq_table]
    )
    acq_table >> acquisition_task
    versioning_tasks["after"] >> _cleanup
    acquisition_task >> _cleanup


sleepcycle()

if __name__ == "__main__":
    sleepcycle().test()
