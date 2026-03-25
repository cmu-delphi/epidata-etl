"""indicator pipeline for nndss (notifiable disease)"""

from datetime import datetime
from pathlib import Path

from airflow.exceptions import AirflowFailException
from airflow.sdk import Asset, dag, task

import dags.common.utils.constants as GLOBAL_CONST
import dags.delphi_nndss.utils.constants as CONST
from dags.common.operators.s3_postgres_operator import S3ToPostgresOperator
from dags.common.task_groups.versioning import make_versioning_tasks
from dags.common.utils.helper_functions import run_sql
from dags.delphi_nndss.utils.nndss_tasks import make_acq_table, nndss_geomapping, normalize_nndss_table


@dag(
    dag_id=CONST.PIPELINE_ID,
    schedule=None,
    start_date=datetime(2025, 2, 13),
    render_template_as_native_obj=True,
    catchup=False,
    tags=[
        GLOBAL_CONST.TAG_REAL_INDICATOR,
        GLOBAL_CONST.TAG_UNDER_CONSTRUCTION,
        GLOBAL_CONST.TAG_ASSET_CONSUMER,
    ],
    template_searchpath=[
        f"{GLOBAL_CONST.BASE_SQL_PATH}/nndss",
        f"{GLOBAL_CONST.BASE_SQL_PATH}/common",
        f"{GLOBAL_CONST.BASE_SQL_PATH}/common/versioning",
        f"{GLOBAL_CONST.BASE_SQL_PATH}/common/geomap",
    ],
    params={**GLOBAL_CONST.VERSIONING_DAG_RUN_PARAMS},
    max_active_runs=1000,
)
def nndss():
    if CONST.AWS_S3_BUCKET is None:
        raise ValueError("AWS_S3_BUCKET environment variable is not set.")

    nndss_asset = Asset(CONST.ASSET_NAME)

    @task(inlets=[nndss_asset], multiple_outputs=True)
    def get_dag_data(triggering_asset_events):
        """Returns a set of useful variables derived from the asset event."""
        asset_event = triggering_asset_events[nndss_asset]
        if len(asset_event) == 0:
            raise ValueError(
                f"There are no events for this asset, {nndss_asset}. Run the dag that generates this asset or manually add one."
            )

        extra = asset_event[-1].extra
        table_prefix = extra["metadata"]
        if table_prefix not in CONST.VALID_PREFIXES:
            raise AirflowFailException(f"{table_prefix} isn't one of the allowed prefixes: {CONST.VALID_PREFIXES}")

        overwrite_flag = extra["backfill"] or CONST.RUNTIME_ENVIRONMENT in ["local", "development"]

        return {
            "s3_filename": extra["filename"],
            "source_date": extra["source_date"],
            "table_prefix": table_prefix,
            "load_table_name": f"{table_prefix}_{extra['source_date']}",
            "normalized_table_name": f"{table_prefix}_normalized_{extra['source_date']}",
            "long_table_name": f"{table_prefix}_{CONST.LONG_TABLE_NAME}_{extra['source_date']}",
            "acq_table_name": f"{table_prefix}_acq_table_{extra['source_date']}",
            "overwrite_flag": overwrite_flag,
            # We have to compute this ahead of time, since we can't do
            # conditional logic on XComs outside a task and S3ToPostgresOperator
            # doesn't do this logic internally.
            "overwrite_helper": "drop-create" if overwrite_flag else "create",
        }

    dag_data = get_dag_data()

    _create_long_table = run_sql.override(task_id="create_long_table")(
        Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/common/create_and_overwrite_tables.sql"),
        params={
            "source": CONST.PIPELINE_ID,
            "table_name": dag_data["long_table_name"],
            "columns": {
                "signal": "TEXT",
                "geo_type": "TEXT",
                "geo_value": "TEXT",
                "fill_method": "TEXT",
                "time_value": "INTEGER",
                "value": "DOUBLE PRECISION",
            },
            "primary_keys": CONST.LONG_TABLE_PRIMARY_KEYS,
            "overwrite": dag_data["overwrite_flag"],
        },
    )

    pull_nndss_from_s3 = S3ToPostgresOperator(
        task_id=f"pull_{CONST.PIPELINE_ID}_from_s3",
        aws_conn_id=CONST.AWS_CONN_ID,
        postgres_conn_id=CONST.PG_CONN_ID,
        s3_bucket=CONST.AWS_S3_BUCKET,
        s3_key=dag_data["s3_filename"],
        postgres_table_name=f"{CONST.PIPELINE_ID}.{dag_data['load_table_name']}",
        schema_types=None,
        mode=dag_data["overwrite_helper"],
        trigger_rule="none_failed_min_one_success",
    )

    normalize_load_table = normalize_nndss_table(dag_data["load_table_name"], dag_data["normalized_table_name"])
    geomapping_task = nndss_geomapping(
        normalized_table_name=dag_data["normalized_table_name"],
        long_table_name=dag_data["long_table_name"],
        source_date_str=dag_data["source_date"],
        crosswalk_version_id=CONST.CROSSWALK_VERSION,
    )

    acq_table = make_acq_table(
        f"{CONST.PIPELINE_ID}.{dag_data['long_table_name']}",
        f"{CONST.PIPELINE_ID}.{dag_data['acq_table_name']}",
    )

    # TODO: Operator does not implement handling for time_values with epiweeks.
    # acquisition_task = AcquisitionOperator(
    #     postgres_conn_id=CONST.PG_CONN_ID,
    #     ssh_conn_id="acquisition_ssh_default",
    #     cronicle_conn_id="cronicle_default",
    #     time_type="week",
    #     issue_date=dag_data["source_date"],
    #     source="nndss",
    #     load_table=acq_table,
    # )

    # 1. Create long table of all the data: signal, week_end, geo_value, fill_method, value. (done above)
    # 2. Setup versioning tables and triggers.
    # 3. Load everything from the single table into the versioned table.
    versioning_tasks = make_versioning_tasks(
        CONST.PG_CONN_ID,
        CONST.PIPELINE_ID,
        column_types={
            "signal": "TEXT",
            "geo_type": "TEXT",
            "geo_value": "TEXT",
            "fill_method": "TEXT",
            "time_value": "INTEGER",
            "value": "DOUBLE PRECISION",
        },
        primary_keys=CONST.LONG_TABLE_PRIMARY_KEYS,
        source_table_name=dag_data["long_table_name"],
        report_ts_nominal=dag_data["source_date"],
        raw_file_name=dag_data["s3_filename"],
        value_columns=["value"],
        triggering_asset=None,
    )

    (dag_data >> _create_long_table >> pull_nndss_from_s3 >> normalize_load_table >> geomapping_task >> acq_table)
    geomapping_task >> versioning_tasks["before"]


nndss()

if __name__ == "__main__":
    nndss().test()
