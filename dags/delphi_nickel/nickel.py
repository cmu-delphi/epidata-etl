"""indicator pipeline for nickel"""

import os
from datetime import datetime, timedelta

from airflow.sdk import Asset, dag, task, task_group
from dotenv import load_dotenv

import dags.delphi_nickel.utils.constants as CONST
from dags.common.operators.acq_operator import AcquisitionOperator
from dags.common.operators.geomap_operator import GeomapOperator
from dags.common.operators.s3_postgres_operator import S3ToPostgresOperator
from dags.common.operators.sql_double_template import SQLExecuteQueryDoubleOperator
from dags.common.task_groups.versioning import make_versioning_tasks
from dags.common.utils.constants import VERSIONING_DAG_RUN_PARAMS
from dags.common.utils.helper_functions import (
    get_asset,
    get_report_ts_actual
)

load_dotenv()

# Required constants, commonly used in most dags
AIRFLOW_HOME = os.environ["AIRFLOW_HOME"]
BASE_SQL_PATH = f"{AIRFLOW_HOME}/include/sql"
RUNTIME_ENVIRONMENT = os.getenv("RUNTIME_ENVIRONMENT")

S3_KEY = "{{ ti.xcom_pull(task_ids='generate_s3_key') }}"
# Coverage is not good enough for nation aggregation to be useful
GEOS = ["hhs", "hrr", "msa", "county"] #, "state"]
CROSSWALK_VERSION = 20251017

POKE_INTERVAL_MINUTES = 15
# If "day", then the second report in a day will be treated as a patch. If
# "week", then the second report in a week will be treated as a patch. If
# "hour", then the second report in an hour will be treated as a patch. And so
# on.
DAG_REPORT_CADENCE = "week"

SOURCE_TABLE_PREFIX = "pull_data"
SOURCE_TABLE_NAME = f"{SOURCE_TABLE_PREFIX}_{ds_nodash_str}"
LONG_TABLE_PREFIX = f"{CONST.PIPELINE_ID}_long"
LONG_TABLE_NAME = f"{LONG_TABLE_PREFIX}_{ds_nodash_str}"

@dag(
    dag_id=CONST.PIPELINE_ID,
    schedule=Asset(CONST.ASSET_NAME),
    start_date=datetime(2025, 12, 1),
    render_template_as_native_obj=True,
    catchup=False,
    tags=["indicator", CONST.PIPELINE_ID],
    dagrun_timeout=timedelta(minutes=240),
    template_searchpath=[
        f"{BASE_SQL_PATH}/{CONST.PIPELINE_ID}",
        f"{BASE_SQL_PATH}/common",
        f"{BASE_SQL_PATH}/common/versioning",
        f"{BASE_SQL_PATH}/common/geomap",
    ],
    params={**VERSIONING_DAG_RUN_PARAMS},
    max_active_runs=1,
)
def nickel():
    nickel_asset = Asset(CONST.ASSET_NAME)

    @task(inlets=[nickel_asset])
    def get_filename(triggering_asset_events):
        """Get the filename from the asset"""
        return get_asset(triggering_asset_events, nickel_asset, "filename")

    # TODO may want a task checking if this file has already been inserted
    @task(inlets=[nickel_asset])
    def get_ds_nodash(triggering_asset_events):
        """Get the logical date, either from local context, or from the asset."""
        return get_asset(triggering_asset_events, nickel_asset, "ds_nodash")

    @task(inlets=[nickel_asset])
    def get_ts(triggering_asset_events):
        """Get the logical date, either from local context, or from the asset."""
        return get_asset(triggering_asset_events, nickel_asset, "ts")

    filename = get_filename()
    ts = get_ts()
    ds_nodash_str = get_ds_nodash()

    create_nickel_table = SQLExecuteQueryDoubleOperator(
        task_id="create_pull_table",
        conn_id=CONST.PG_CONN_ID,
        sql="create_and_overwrite_tables.sql",
        inlets=[nickel_asset],
        params={
            "table_name": SOURCE_TABLE_NAME,
            "columns": CONST.SOURCE_COLUMNS,
            "runtime_environment": RUNTIME_ENVIRONMENT,
            "source": CONST.PIPELINE_ID,
        },
    )

    create_long_table = SQLExecuteQueryDoubleOperator(
        task_id="create_long_table",
        conn_id=CONST.PG_CONN_ID,
        sql="create_and_overwrite_tables.sql",
        params={
            "source": CONST.PIPELINE_ID,
            "table_name": LONG_TABLE_NAME,
            "columns": {
                "signal": "VARCHAR(255)",
                "geo_type": "VARCHAR(255)",
                "geo_value": "VARCHAR(255)",
                "fill_method": "VARCHAR(255)",
                "reference_date": "DATE",
                "val": "DOUBLE PRECISION",
                "std": "DOUBLE PRECISION",
            },
            "primary_keys": ["signal", "geo_type", "geo_value", "fill_method", "reference_date"],
            "runtime_environment": RUNTIME_ENVIRONMENT,
        },
    )

    pull_nickel_from_s3 = S3ToPostgresOperator(
        task_id=f"pull_{CONST.PIPELINE_ID}_from_s3",
        s3_bucket=CONST.AWS_S3_BUCKET,
        s3_key=filename,
        postgres_table_name=f"{CONST.PIPELINE_ID}.{SOURCE_TABLE_PREFIX}_{ds_nodash_str}",
        schema_types=CONST.SOURCE_COLUMNS,
        postgres_conn_id=CONST.PG_CONN_ID,
        aws_conn_id=CONST.AWS_CONN_ID,
        mode="truncate",
        trigger_rule="none_failed_min_one_success",
    )

    table_name_normalized = f"pull_data_normalized_{ds_nodash_str}"
    normalize_nickel_table = SQLExecuteQueryDoubleOperator(
        task_id="normalize_nickel_table",
        conn_id=CONST.PG_CONN_ID,
        sql="normalize_nickel_table.sql",
        params={
            "source": CONST.PIPELINE_ID,
            "from_table_name": SOURCE_TABLE_NAME,
            "to_table_name": table_name_normalized,
            # Remove rows where all key columns are missing
            "columns_all_null": list(CONST.RAW_LOCATION_COLUMNS.keys()),
            # Drop unused encountertypes
            "encountertypes_to_keep": list(set(CONST.ENCOUNTERTYPES_MAP.values())),
        },
    )

    # Group encountertypes according to CONST.ENCOUNTERTYPES_MAP
    TABLE_NAME_GROUPED_ENCOUNTERS = f"combined_encounters_data_normalized_{ds_nodash_str}"
    group_encountertypes = SQLExecuteQueryDoubleOperator(
        task_id="create_combined_encounter_groups",
        conn_id=CONST.PG_CONN_ID,
        sql="create_combined_encounter_groups.sql",
        params={
            "source": CONST.PIPELINE_ID,
            "from_table_name": table_name_normalized,
            "to_table_name": TABLE_NAME_GROUPED_ENCOUNTERS,
            "encountertype_map": CONST.ENCOUNTERTYPES_MAP,
            "value_cols": list(CONST.VALUE_COLUMNS.keys()),
        },
    )

    geomapping_tasks = nickel_geomapping_tasks(CONST.PG_CONN_ID, TABLE_NAME_GROUPED_ENCOUNTERS, ds_nodash_str)

    table_postfix = xx
    sum_7d = SQLExecuteQueryDoubleOperator(
        task_id="calculate_7d_sums",
        conn_id=CONST.PG_CONN_ID,
        sql="calculate_parallel_seven_day_sum.sql",
        params={
            "source_table_name": table_postfix,
            "result_table_name": "summed_" + table_postfix,
            "signal_cols": list(CONST.VALUE_COLUMNS.keys),
            "source": CONST.PIPELINE_ID,
        },
    )

    # Group encountertypes according to CONST.ENCOUNTERTYPES_MAP
    TABLE_NAME_PERC_POS_STD = f"derived_perc_pos_and_std_{ds_nodash_str}"
    calc_percent_positive = SQLExecuteQueryDoubleOperator(
        task_id="calculate_percent_positive_signals_and_stderr",
        conn_id=CONST.PG_CONN_ID,
        sql="calculate_percent_positive.sql",
        params={
            "source": CONST.PIPELINE_ID,
            "from_table_name": LONG_TABLE_NAME,
            "to_table_name": TABLE_NAME_PERC_POS_STD,
            "value_cols": ("val"),
            "reference_col": CONST.REFERENCE_COL,
        },
    )

    # the final step that loads data into the API; all signal processing tasks should ultimately chain to this:
    acquisition_task = AcquisitionOperator(
        postgres_conn_id=CONST.PG_CONN_ID,
        ssh_conn_id="acquisition_ssh_default",
        cronicle_conn_id="cronicle_default",
        time_type=CONST.TIMETYPE,
        issue_date=ds_nodash_str,
    )

    ds_nodash_str >> create_nickel_table
    ds_nodash_str >> pull_nickel_from_s3
    filename >> pull_nickel_from_s3
    ds_nodash_str >> geomapping_tasks
    create_nickel_table >> create_long_table >> pull_nickel_from_s3 >> normalize_nickel_table >> group_encountertypes >> sum_7d >> geomapping_tasks >> calc_percent_positive

    # Versioning MVP.
    # 1. Create long table of all the data: signal, week_end, geo_value, fill_method, value. (done above)
    # 2. Setup versioning tables and triggers.
    # 3. Load everything from the single table into the versioned table.
    versioning_tasks = make_versioning_tasks(
        CONST.PG_CONN_ID,
        CONST.PIPELINE_ID,
        column_types={
            "signal": "VARCHAR(255)",
            "geo_type": "VARCHAR(255)",
            "geo_value": "VARCHAR(255)",
            "fill_method": "VARCHAR(255)",
            "reference_date": "DATE",
            "val": "DOUBLE PRECISION",
            "std": "DOUBLE PRECISION",
        },
        primary_keys=["signal", "geo_type", "geo_value", "fill_method", "reference_date"],
        source_table_name=LONG_TABLE_NAME,
        report_ts_nominal=ts,
        report_ts_actual=get_report_ts_actual(),
        raw_file_name=filename,
        value_column=("val", "std"),
        triggering_asset=None,
    )

    calc_percent_positive >> versioning_tasks["before"]
    calc_percent_positive >> acquisition_task


@task_group
def nickel_geomapping_tasks(db_conn_id: str, table_name_normalized: str, ds_nodash_str: str):
    "Geomapping tasks for Nickel."
    across_geos = []

    for encountertype in set(CONST.ENCOUNTERTYPES_MAP.values()):
        for geo_res in GEOS:
            if geo_res in ["nation", "hhs", "state"]:
                from_code = "state"
                filter_condition = f"encountertype = '{encountertype}'"
                from_geo_col = "state"
            else:
                # "hrr", "msa", "county"
                from_code = "zip"
                filter_condition = f"encountertype = '{encountertype}'"
                from_geo_col = "zip"

            @task_group(group_id=f"{geo_res}__{encountertype}_tasks")
            def extract_geos(from_code, filter_condition):
                geo_across_signals = []
                for signal in CONST.VALUE_COLUMNS.keys():
                    if signal == CONST.REFERENCE_COL:
                        continue
                    encounter_p_signal = f"{encountertype}_{signal}"

                    @task_group(group_id=f"{signal}_tasks")
                    def extract_signals():
                        make_tables = []
                        ## TODO: Due to poor coverage of this source, it seems misleading to use the fill_ave method.
                        for fill_type in ["zero"]:
                            to_table_name = f"{signal}_f{fill_type[0]}__{geo_res}__{encountertype}__{ds_nodash_str}"
                            make_geo_table_fill = GeomapOperator(
                                task_id=f"extract_{geo_res}_{encountertype}_{signal}_table_fill_{fill_type}",
                                conn_id=db_conn_id,
                                rate_like=False,
                                missing_fill_ave=fill_type == "ave",
                                source=CONST.PIPELINE_ID,
                                from_table_name=table_name_normalized,
                                to_table_name=to_table_name,
                                from_code=from_code,
                                to_code=geo_res,
                                data_col=(signal, CONST.REFERENCE_COL),
                                group_by_cols=["reference_date"],
                                filter_conditions=filter_condition,
                                from_geo_col=from_geo_col,
                                crosswalk_version_id=CROSSWALK_VERSION,
                                pool="postgres_pool",
                            )
                            move_to_single_table = SQLExecuteQueryDoubleOperator(
                                task_id=f"merge_{geo_res}_{encountertype}_{signal}_{fill_type}",
                                conn_id=CONST.PG_CONN_ID,
                                sql=f"""
                                    INSERT INTO {CONST.PIPELINE_ID}.{LONG_TABLE_NAME} (
                                        signal, geo_type, geo_value, fill_method, reference_date, val
                                    )
                                    SELECT '{encounter_p_signal}', '{geo_res}', geo_value, '{fill_type}', reference_date, val, {CONST.REFERENCE_COL}
                                    FROM {CONST.PIPELINE_ID}.{to_table_name};
                                """,
                                pool="postgres_pool",
                            )
                            make_geo_table_fill >> move_to_single_table
                            make_tables.append(make_geo_table_fill)
                        return make_tables

                    geo_across_signals.append(extract_signals())
                return geo_across_signals

            across_geos.append(extract_geos(from_code, filter_condition))
    across_geos


nickel()

if __name__ == "__main__":
    nickel().test()
