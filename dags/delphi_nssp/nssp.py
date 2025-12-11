"""indicator pipeline for nssp"""

import copy
import os
from datetime import datetime, timedelta

from airflow.sdk import Asset, dag, task, task_group
from dotenv import load_dotenv

import dags.common.utils.constants as GLOBAL_CONST
import dags.delphi_nssp.utils.constants as CONST
from dags.common.operators.acq_operator import AcquisitionOperator
from dags.common.operators.geomap_operator import GeomapOperator
from dags.common.operators.s3_postgres_operator import S3ToPostgresOperator
from dags.common.operators.sql_double_template import SQLExecuteQueryDoubleOperator
from dags.common.task_groups.versioning import make_versioning_tasks
from dags.common.utils.helper_functions import (
    get_asset,
    get_report_ts_actual,
)

load_dotenv()

# Required constants, commonly used in most dags
AIRFLOW_HOME = os.environ["AIRFLOW_HOME"]
BASE_SQL_PATH = f"{AIRFLOW_HOME}/include/sql"
RUNTIME_ENVIRONMENT = os.getenv("RUNTIME_ENVIRONMENT")

S3_KEY = "{{ ti.xcom_pull(task_ids='generate_s3_key') }}"
GEOS = os.getenv("NSSP_GEOS", "nation,state,hhs,hrr,msa,county,hsa_nci").split(",")
CROSSWALK_VERSION = 20251017

params = {
    "signals": {
        "percent_visits_combined": "pct_ed_visits_combined",
        "percent_visits_covid": "pct_ed_visits_covid",
        "percent_visits_influenza": "pct_ed_visits_influenza",
        "percent_visits_rsv": "pct_ed_visits_rsv",
        "percent_visits_smoothed": "smoothed_pct_ed_visits_combined",
        "percent_visits_smoothed_1": "smoothed_pct_ed_visits_influenza",
        "percent_visits_smoothed_covid": "smoothed_pct_ed_visits_covid",
        "percent_visits_smoothed_rsv": "smoothed_pct_ed_visits_rsv",
    }
}
LONG_TABLE_PREFIX = "nssp_long"
SOURCE_TABLE_PREFIX = "pull_data"
POKE_INTERVAL_MINUTES = 15
# If "day", then the second report in a day will be treated as a patch. If
# "week", then the second report in a week will be treated as a patch. If
# "hour", then the second report in an hour will be treated as a patch. And so
# on.
DAG_REPORT_CADENCE = "day"


@dag(
    dag_id=CONST.PIPELINE_ID,
    schedule=Asset(CONST.ASSET_NAME),
    start_date=datetime(2024, 4, 17),
    render_template_as_native_obj=True,
    catchup=False,
    tags=[GLOBAL_CONST.TAG_REAL_INDICATOR, "nssp", GLOBAL_CONST.TAG_ASSET_CONSUMER],
    dagrun_timeout=timedelta(minutes=240),
    template_searchpath=[
        f"{BASE_SQL_PATH}/nssp",
        f"{BASE_SQL_PATH}/common",
        f"{BASE_SQL_PATH}/common/versioning",
        f"{BASE_SQL_PATH}/common/geomap",
    ],
    params={**GLOBAL_CONST.VERSIONING_DAG_RUN_PARAMS},
    max_active_runs=1000,
)
def nssp():
    nssp_asset = Asset(CONST.ASSET_NAME)

    @task(inlets=[nssp_asset])
    def get_filename(triggering_asset_events):
        """Get the filename from the asset"""
        return get_asset(triggering_asset_events, nssp_asset, "filename")

    # TODO may want a task checking if this file has already been inserted
    @task(inlets=[nssp_asset])
    def get_source_date(triggering_asset_events):
        """Get the logical date, either from local context, or from the asset."""
        return get_asset(triggering_asset_events, nssp_asset, "source_date")

    @task(inlets=[nssp_asset])
    def get_delphi_ts(triggering_asset_events):
        """Get the logical date, either from local context, or from the asset."""
        return get_asset(triggering_asset_events, nssp_asset, "delphi_ts")

    filename = get_filename()
    delphi_ts = get_delphi_ts()

    source_date_str = get_source_date()

    create_nssp_table = SQLExecuteQueryDoubleOperator(
        task_id="create_pull_table",
        conn_id=CONST.PG_CONN_ID,
        sql="create_and_overwrite_tables.sql",
        inlets=[nssp_asset],
        params={
            "table_name": f"{SOURCE_TABLE_PREFIX}_{source_date_str}",
            "columns": CONST.ALL_SOCRATA_COLUMNS,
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
            "table_name": f"{LONG_TABLE_PREFIX}_{source_date_str}",
            "columns": {
                "signal": "VARCHAR(255)",
                "geo_type": "VARCHAR(255)",
                "geo_value": "VARCHAR(255)",
                "fill_method": "VARCHAR(255)",
                "time_value": "DATE",
                "val": "DOUBLE PRECISION",
            },
            "primary_keys": ["signal", "geo_type", "geo_value", "fill_method", "time_value"],
            "runtime_environment": RUNTIME_ENVIRONMENT,
        },
    )

    pull_nssp_from_s3 = S3ToPostgresOperator(
        task_id=f"pull_{CONST.PIPELINE_ID}_from_s3",
        s3_bucket=CONST.AWS_S3_BUCKET,
        s3_key=filename,
        postgres_table_name=f"{CONST.PIPELINE_ID}.{SOURCE_TABLE_PREFIX}_{source_date_str}",
        schema_types=CONST.ALL_SOCRATA_COLUMNS,
        postgres_conn_id=CONST.PG_CONN_ID,
        aws_conn_id=CONST.AWS_CONN_ID,
        # week_end comes in the format "2022-10-01T00:00:00.000"
        datetime_formats={"%Y-%m-%dT%H:%M:%S%.3f": "week_end"},
        mode="truncate",
        trigger_rule="none_failed_min_one_success",
    )
    # TODO: Standardize this across DAGs?
    table_name_normalized = f"pull_data_normalized_{source_date_str}"
    rename_mapping = copy.deepcopy(CONST.SOCRATA_SIGNALS_MAP)
    rename_mapping[CONST.DATE_COLUMN_NAME] = "time_value"
    normalize_nssp_table = SQLExecuteQueryDoubleOperator(
        task_id="normalize_nssp_table",
        conn_id=CONST.PG_CONN_ID,
        sql="normalize_nssp_table.sql",
        params={
            "source": CONST.PIPELINE_ID,
            "from_table_name": f"{SOURCE_TABLE_PREFIX}_{source_date_str}",
            "to_table_name": table_name_normalized,
            "rename_column_mapping": list(rename_mapping.items()),
            "columns_to_check": list(CONST.SOCRATA_SIGNALS_MAP.values()),
            "key_columns": CONST.NORMALIZED_KEY_COLUMNS,
            "all_columns": list(CONST.ALL_SOCRATA_COLUMNS.keys()),
        },
    )
    geomapping_tasks = nssp_geomapping_tasks(CONST.PG_CONN_ID, table_name_normalized, source_date_str)

    # the final step that loads data into the API; all signal processing Tasks should ultimately chain to this:
    acquisition_task = AcquisitionOperator(
        postgres_conn_id=CONST.PG_CONN_ID,
        ssh_conn_id="acquisition_ssh_default",
        cronicle_conn_id="cronicle_default",
        time_type="week",
        issue_date=source_date_str,
    )

    source_date_str >> create_nssp_table
    source_date_str >> pull_nssp_from_s3
    filename >> pull_nssp_from_s3
    source_date_str >> geomapping_tasks
    create_nssp_table >> create_long_table >> pull_nssp_from_s3 >> normalize_nssp_table >> geomapping_tasks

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
            "time_value": "DATE",
            "val": "DOUBLE PRECISION",
        },
        primary_keys=["signal", "geo_type", "geo_value", "fill_method", "time_value"],
        source_table_name=f"{LONG_TABLE_PREFIX}_{source_date_str}",
        report_ts_nominal=delphi_ts,
        report_ts_actual=get_report_ts_actual(),
        raw_file_name=filename,
        value_column="val",
        triggering_asset=None,
    )

    geomapping_tasks >> versioning_tasks["before"]
    geomapping_tasks >> acquisition_task


@task_group
def nssp_geomapping_tasks(db_conn_id: str, table_name_normalized: str, source_date_str: str):
    "Geomapping tasks for NSSP."
    # TODO: Our schema isn't consistent. The nation and state tables contain every signal
    # in a single table, but the rest of the geographies have a table for each signal.
    # We should standardize this.

    # Since national-level data is already present in the data, we just need to
    # filter out the state and county data.

    @task_group
    def nation_tasks():
        map_nation_tasks = []
        for signal in CONST.SOCRATA_SIGNALS_MAP.values():
            table_name = f"{signal}__nation__{source_date_str}"
            map_nation = SQLExecuteQueryDoubleOperator(
                task_id=f"extract_{signal}_nation_table",
                conn_id=db_conn_id,
                sql=f"""
                    DROP TABLE IF EXISTS {CONST.PIPELINE_ID}.{table_name};
                    CREATE TABLE {CONST.PIPELINE_ID}.{table_name} AS
                    SELECT time_value, 'us' as geo_value, {signal} as val
                    FROM {CONST.PIPELINE_ID}.{table_name_normalized} data_table
                    WHERE data_table.geography = 'United States'
                    ORDER BY geo_value, time_value DESC;
                """,
                pool="geomap_pool",
            )

            move_to_single_table = SQLExecuteQueryDoubleOperator(
                task_id=f"merge_{signal}_nation",
                conn_id=CONST.PG_CONN_ID,
                sql=f"""
                    INSERT INTO {CONST.PIPELINE_ID}.{LONG_TABLE_PREFIX}_{source_date_str} (
                        signal, geo_type, geo_value, fill_method, time_value, val
                    )
                    SELECT '{signal}' as signal, 'nation' as geo_type, geo_value, 'source' as fill_method, time_value, val
                    FROM {CONST.PIPELINE_ID}.{table_name};
                """,
                pool="geomap_pool",
            )
            map_nation >> move_to_single_table
            map_nation_tasks.append(map_nation)
        return map_nation_tasks

    @task_group
    def state_tasks():
        map_state_tasks = []
        for signal in CONST.SOCRATA_SIGNALS_MAP.values():
            table_name = f"{signal}__state__{source_date_str}"
            # The whole point here is just to go from state_name to state (e.g.
            # Texas to TX). It's 1-to-1 mapping, so no aggregation is done.
            map_state = GeomapOperator(
                task_id=f"extract_state_{signal}_table",
                conn_id=db_conn_id,
                rate_like=True,
                missing_fill_ave=False,
                source=CONST.PIPELINE_ID,
                from_table_name=table_name_normalized,
                to_table_name=table_name,
                from_code="state_name",
                to_code="state",
                data_col=signal,
                group_by_cols=["time_value"],
                filter_conditions="data_table.county = 'All' AND data_table.geography != 'United States'",
                from_geo_col="geography",
                crosswalk_version_id=CROSSWALK_VERSION,
                pool="geomap_pool",
            )
            move_to_single_table = SQLExecuteQueryDoubleOperator(
                task_id=f"merge_{signal}_state",
                conn_id=CONST.PG_CONN_ID,
                sql=f"""
                    INSERT INTO {CONST.PIPELINE_ID}.{LONG_TABLE_PREFIX}_{source_date_str} (
                        signal, geo_type, geo_value, fill_method, time_value, val
                    )
                    SELECT '{signal}' as signal, 'state' as geo_type, geo_value, 'source' as fill_method, time_value, val
                    FROM {CONST.PIPELINE_ID}.{table_name};
                """,
                pool="geomap_pool",
            )
            map_state >> move_to_single_table
            map_state_tasks.append(map_state)
        return map_state_tasks

    @task_group
    def county_tasks():
        map_county_tasks = []
        for signal in CONST.SOCRATA_SIGNALS_MAP.values():
            table_name = f"{signal}__county__{source_date_str}"
            map_county = SQLExecuteQueryDoubleOperator(
                task_id=f"extract_{signal}_county_table",
                conn_id=db_conn_id,
                sql=f"""
                    DROP TABLE IF EXISTS {CONST.PIPELINE_ID}.{table_name};
                    CREATE TABLE {CONST.PIPELINE_ID}.{table_name} AS
                    SELECT time_value, data_table.fips as geo_value, {signal} as val
                    FROM {CONST.PIPELINE_ID}.{table_name_normalized} data_table
                    WHERE data_table.county != 'All' AND data_table.geography != 'United States'
                    ORDER BY geo_value, time_value DESC;
                """,
                pool="geomap_pool",
            )
            move_to_single_table = SQLExecuteQueryDoubleOperator(
                task_id=f"merge_{signal}_county",
                conn_id=CONST.PG_CONN_ID,
                sql=f"""
                    INSERT INTO {CONST.PIPELINE_ID}.{LONG_TABLE_PREFIX}_{source_date_str} (
                        signal, geo_type, geo_value, fill_method, time_value, val
                    )
                    SELECT '{signal}' as signal, 'county' as geo_type, geo_value, 'source' as fill_method, time_value, val
                    FROM {CONST.PIPELINE_ID}.{table_name};
                """,
                pool="geomap_pool",
            )
            map_county >> move_to_single_table
            map_county_tasks.append(map_county)
        return map_county_tasks

    @task_group
    def hsa_nci_tasks():
        map_hsa_nci_tasks = []
        for signal in CONST.SOCRATA_SIGNALS_MAP.values():
            table_name = f"{signal}__hsa_nci__{source_date_str}"
            map_hsa_nci = SQLExecuteQueryDoubleOperator(
                task_id=f"extract_{signal}_hsa_nci_table",
                conn_id=db_conn_id,
                # We use MIN here just to pick a representative value, since all
                # the values in a given HSA-NCI level are the same (the data is
                # reported at the HSA-NCI level). We could use ANY_VALUE, if our
                # Postgres was 16+, it's 12 on our local dev.
                sql=f"""
                    DROP TABLE IF EXISTS {CONST.PIPELINE_ID}.{table_name};
                    CREATE TABLE {CONST.PIPELINE_ID}.{table_name} AS
                    SELECT time_value, data_table.hsa_nci_id as geo_value, MIN(data_table.{signal}) as val
                    FROM {CONST.PIPELINE_ID}.{table_name_normalized} data_table
                    WHERE data_table.hsa_nci_id IS NOT NULL AND data_table.hsa_nci_id != 'All'
                    GROUP BY time_value, geo_value
                    ORDER BY geo_value, time_value DESC;
                """,
                pool="geomap_pool",
            )
            move_to_single_table = SQLExecuteQueryDoubleOperator(
                task_id=f"merge_{signal}_hsa_nci",
                conn_id=CONST.PG_CONN_ID,
                sql=f"""
                    INSERT INTO {CONST.PIPELINE_ID}.{LONG_TABLE_PREFIX}_{source_date_str} (
                        signal, geo_type, geo_value, fill_method, time_value, val
                    )
                    SELECT '{signal}' as signal, 'hsa_nci' as geo_type, geo_value, 'source' as fill_method, time_value, val
                    FROM {CONST.PIPELINE_ID}.{table_name};
                """,
                pool="geomap_pool",
            )
            map_hsa_nci >> move_to_single_table
            map_hsa_nci_tasks.append(map_hsa_nci)
        return map_hsa_nci_tasks

    across_geos = nation_tasks() + state_tasks() + county_tasks() + hsa_nci_tasks()
    for geo_res in GEOS:
        # Nation state hsa_nci and county are already handled above
        if geo_res in ["nation", "state", "county", "hsa_nci"]:
            continue
            # TODO possibly add a sensor to auto-trigger the geo mapping portion if the relevant geo mapping tables change
        if geo_res == "hhs":
            from_code = "state_name"
            filter_condition = "data_table.county = 'All' AND data_table.geography != 'United States'"
            from_geo_col = "geography"
        else:
            from_code = "county"
            filter_condition = "data_table.county != 'All' AND data_table.geography != 'United States'"
            from_geo_col = "fips"

        @task_group(group_id=f"{geo_res}_tasks")
        def extract_geos(from_code, filter_condition):
            geo_across_signals = []
            for signal in CONST.SOCRATA_SIGNALS_MAP.values():

                @task_group(group_id=f"{signal}_tasks")
                def extract_signals():
                    make_tables = []
                    for fill_type in ["zero", "ave"]:
                        to_table_name = f"{signal}_f{fill_type[0]}__{geo_res}__{source_date_str}"
                        make_geo_table_fill = GeomapOperator(
                            task_id=f"extract_{geo_res}_{signal}_table_fill_{fill_type}",
                            conn_id=db_conn_id,
                            rate_like=True,
                            missing_fill_ave=fill_type == "ave",
                            source=CONST.PIPELINE_ID,
                            from_table_name=table_name_normalized,
                            to_table_name=to_table_name,
                            from_code=from_code,
                            to_code=geo_res,
                            data_col=signal,
                            group_by_cols=["time_value"],
                            filter_conditions=filter_condition,
                            from_geo_col=from_geo_col,
                            crosswalk_version_id=CROSSWALK_VERSION,
                            pool="geomap_pool",
                        )
                        move_to_single_table = SQLExecuteQueryDoubleOperator(
                            task_id=f"merge_{geo_res}_{signal}_{fill_type}",
                            conn_id=CONST.PG_CONN_ID,
                            sql=f"""
                                INSERT INTO {CONST.PIPELINE_ID}.{LONG_TABLE_PREFIX}_{source_date_str} (
                                    signal, geo_type, geo_value, fill_method, time_value, val
                                )
                                SELECT '{signal}' as signal, '{geo_res}' as geo_type, geo_value, '{fill_type}' as fill_method, time_value, val
                                FROM {CONST.PIPELINE_ID}.{to_table_name};
                            """,
                            pool="geomap_pool",
                        )
                        make_geo_table_fill >> move_to_single_table
                        make_tables.append(make_geo_table_fill)
                    return make_tables

                geo_across_signals.append(extract_signals())
            return geo_across_signals

        across_geos.append(extract_geos(from_code, filter_condition))
    across_geos


nssp()

if __name__ == "__main__":
    nssp().test()


# TODO edit this out
