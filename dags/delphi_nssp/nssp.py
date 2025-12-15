"""indicator pipeline for nssp"""

import os
from datetime import datetime, timedelta

from airflow.sdk import Asset, dag, task, task_group
from dotenv import load_dotenv

import dags.delphi_nssp.utils.constants as CONST
from dags.common.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.operators.acq_operator import AcquisitionOperator
from dags.common.operators.geomap_operator import GeomapOperator
from dags.common.operators.s3_postgres_operator import S3ToPostgresOperator
from dags.common.operators.sql_double_template import SQLExecuteQueryDoubleOperator
from dags.common.task_groups.versioning import make_versioning_tasks
from dags.common.utils.constants import VERSIONING_DAG_RUN_PARAMS
from dags.common.utils.helper_functions import (
    get_asset,
    get_report_ts_actual,
)
from dags.delphi_nssp.utils.nssp_tasks import normalize_nssp_table

load_dotenv()

# Required constants, commonly used in most dags
AIRFLOW_HOME = os.environ["AIRFLOW_HOME"]
BASE_SQL_PATH = f"{AIRFLOW_HOME}/include/sql"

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
    tags=["indicator", "nssp"],
    dagrun_timeout=timedelta(minutes=240),
    template_searchpath=[
        f"{BASE_SQL_PATH}/nssp",
        f"{BASE_SQL_PATH}/common",
        f"{BASE_SQL_PATH}/common/versioning",
        f"{BASE_SQL_PATH}/common/geomap",
    ],
    params={**VERSIONING_DAG_RUN_PARAMS},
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

    create_long_table = SQLExecuteQueryDoubleOperator(
        task_id="create_long_table",
        conn_id=CONST.PG_CONN_ID,
        sql="create_and_overwrite_tables.sql",
        params={
            "source": CONST.PIPELINE_ID,
            "table_name": f"{CONST.LONG_TABLE_PREFIX}_{source_date_str}",
            "columns": {
                "signal": "VARCHAR(255)",
                "geo_type": "VARCHAR(255)",
                "geo_value": "VARCHAR(255)",
                "fill_method": "VARCHAR(255)",
                "time_value": "DATE",
                "val": "DOUBLE PRECISION",
            },
            "primary_keys": ["signal", "geo_type", "geo_value", "fill_method", "time_value"],
            "runtime_environment": CONST.RUNTIME_ENVIRONMENT,
        },
    )

    pull_nssp_from_s3 = S3ToPostgresOperator(
        task_id=f"pull_{CONST.PIPELINE_ID}_from_s3",
        s3_bucket=CONST.AWS_S3_BUCKET,
        s3_key=filename,
        postgres_table_name=f"{CONST.PIPELINE_ID}.{CONST.SOURCE_TABLE_PREFIX}_{source_date_str}",
        schema_types=None,
        postgres_conn_id=CONST.PG_CONN_ID,
        aws_conn_id=CONST.AWS_CONN_ID,
        # week_end comes in the format "2022-10-01T00:00:00.000"
        datetime_formats={"%Y-%m-%dT%H:%M:%S%.3f": "week_end"},
        mode="create",
        trigger_rule="none_failed_min_one_success",
    )
    # TODO: Standardize this across DAGs?
    table_name_normalized = f"pull_data_normalized_{source_date_str}"

    signal_columns = normalize_nssp_table(
        source_date_str,
        table_name_normalized,
    )
    geomapping_group = nssp_geomapping_tasks(CONST.PG_CONN_ID, table_name_normalized, source_date_str, signal_columns)

    # the final step that loads data into the API; all signal processing Tasks should ultimately chain to this:
    acquisition_task = AcquisitionOperator(
        postgres_conn_id=CONST.PG_CONN_ID,
        ssh_conn_id="acquisition_ssh_default",
        cronicle_conn_id="cronicle_default",
        time_type="week",
        issue_date=source_date_str,
    )

    source_date_str >> pull_nssp_from_s3
    filename >> pull_nssp_from_s3
    source_date_str >> geomapping_group
    source_date_str >> create_long_table >> pull_nssp_from_s3 >> signal_columns >> geomapping_group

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
        source_table_name=f"{CONST.LONG_TABLE_PREFIX}_{source_date_str}",
        report_ts_nominal=delphi_ts,
        report_ts_actual=get_report_ts_actual(),
        raw_file_name=filename,
        value_column="val",
        triggering_asset=None,
    )

    geomapping_group >> versioning_tasks["before"]
    geomapping_group >> acquisition_task


@task_group
def nssp_geomapping_tasks(db_conn_id: str, table_name_normalized: str, source_date_str: str, signal_columns):
    "Geomapping tasks for NSSP."
    # TODO: Our schema isn't consistent. The nation and state tables contain every signal
    # in a single table, but the rest of the geographies have a table for each signal.
    # We should standardize this.

    # Since national-level data is already present in the data, we just need to
    # filter out the state and county data.

    across_geos = []
    for geo_res in ["nation", "county", "hsa_nci"]:
        if geo_res == "nation":
            filter_condition = "data_table.geography = 'United States'"
            geo_value_col = "'us'"
        elif geo_res == "county":
            filter_condition = "data_table.county != 'All' AND data_table.geography != 'United States'"
            geo_value_col = "data_table.fips"
        elif geo_res == "nci_hsa":
            filter_condition = "data_table.county != 'All' AND data_table.geography != 'United States'"
            geo_value_col = "data_table.hsa_nci_id"

        @task_group(group_id=f"{geo_res}_tasks")
        def extracting_tasks(geo_res, source_date_str, signal_columns):
            @task(pool="geomap_pool", map_index_template="{{ signal }}")
            def extract_present(geo_res, source_date_str, signal, **context):
                table_name = f"{signal}__{geo_res}__{source_date_str}"
                pg_hook = PostgresHookDelphi(postgres_conn_id=CONST.PG_CONN_ID)
                pg_hook.run_template(
                    sql=f"""
                        DROP TABLE IF EXISTS {CONST.PIPELINE_ID}.{table_name};
                        CREATE TABLE {CONST.PIPELINE_ID}.{table_name} AS
                        SELECT time_value, {geo_value_col} as geo_value, {signal} as val
                        FROM {CONST.PIPELINE_ID}.{table_name_normalized} data_table
                        WHERE {filter_condition} 
                        ORDER BY geo_value, time_value DESC;
                    """,
                    params={},
                    context=context,
                )
                return table_name

            @task(pool="geomap_pool", map_index_template="{{ signal }}")
            def merge_present_into_long_table(geo_res, source_date_str, signal, **context):
                table_name = f"{signal}__{geo_res}__{source_date_str}"
                pg_hook = PostgresHookDelphi(postgres_conn_id=CONST.PG_CONN_ID)
                pg_hook.run_template(
                    sql=f"""
                        INSERT INTO {CONST.PIPELINE_ID}.{CONST.LONG_TABLE_PREFIX}_{source_date_str} (
                            signal, geo_type, geo_value, fill_method, time_value, val
                        )
                        SELECT '{signal}' as signal, '{geo_res}' as geo_type, geo_value, 'source' as fill_method, time_value, val
                        FROM {CONST.PIPELINE_ID}.{table_name} data_table;
                    """,
                    params={},
                    context=context,
                )

            # map both over signal columns and then pair
            mapped_extract = extract_present.partial(
                geo_res=geo_res,
                source_date_str=source_date_str,
            ).expand(signal=signal_columns)
            mapped_merge = merge_present_into_long_table.partial(
                geo_res=geo_res, source_date_str=source_date_str
            ).expand(signal=signal_columns)
            return mapped_extract >> mapped_merge

        across_geos.append(extracting_tasks(geo_res, source_date_str, signal_columns))

    for geo_res in GEOS:
        # Nation state hsa_nci and county are already handled above
        if geo_res in ["nation", "county", "hsa_nci"]:
            continue
            # TODO possibly add a sensor to auto-trigger the geo mapping portion if the relevant geo mapping tables change
        if geo_res in ["state", "hhs"]:
            from_code = "state_name"
            filter_condition = "data_table.county = 'All' AND data_table.geography != 'United States'"
            from_geo_col = "geography"
        else:
            from_code = "county"
            filter_condition = "data_table.county != 'All' AND data_table.geography != 'United States'"
            from_geo_col = "fips"

        @task_group(group_id=f"{geo_res}_tasks")
        def extract_geos(from_code, filter_condition, geo_res, source_date_str):
            @task(pool="geomap_pool", map_index_template="{{ signal }}")
            def get_geo_table_kwargs(fill_type, signal, geo_res, source_date_str):
                return {
                    "to_table_name": f"{signal}_f{fill_type[0]}__{geo_res}__{source_date_str}",
                    "data_col": signal,
                }

            make_tables = []
            for fill_type in ["zero", "ave"]:
                geo_table_kwargs = (
                    get_geo_table_kwargs.override(task_id=f"get_geo_table_kwargs_{fill_type}")
                    .partial(fill_type=fill_type, geo_res=geo_res, source_date_str=source_date_str)
                    .expand(signal=signal_columns)
                )
                make_geo_table_fill = GeomapOperator.partial(
                    task_id=f"extract_{geo_res}_table_fill_{fill_type}",
                    conn_id=db_conn_id,
                    rate_like=True,
                    missing_fill_ave=fill_type == "ave",
                    source=CONST.PIPELINE_ID,
                    from_table_name=table_name_normalized,
                    from_code=from_code,
                    to_code=geo_res,
                    group_by_cols=["time_value"],
                    filter_conditions=filter_condition,
                    from_geo_col=from_geo_col,
                    crosswalk_version_id=CROSSWALK_VERSION,
                    pool="geomap_pool",
                    map_index_template="{{ task.params['data_cols'][0][0] }}",
                ).expand_kwargs(geo_table_kwargs)

                @task(pool="geomap_pool", map_index_template="{{ signal }}")
                def merge_into_long_table(signal, geo_res, fill_type, source_date_str, **context):
                    if geo_res == "state" and fill_type == "ave":
                        # this is a duplicate of the the other data and we shouldn't include it
                        return
                    elif geo_res == "state" and fill_type == "zero":
                        insert_fill_type = "source"
                    else:
                        insert_fill_type = fill_type
                    to_table_name = f"{signal}_f{fill_type[0]}__{geo_res}__{source_date_str}"
                    pg_hook = PostgresHookDelphi(postgres_conn_id=CONST.PG_CONN_ID)
                    pg_hook.run_template(
                        sql=f"""
                            INSERT INTO {CONST.PIPELINE_ID}.{CONST.LONG_TABLE_PREFIX}_{source_date_str} (
                                signal, geo_type, geo_value, fill_method, time_value, val
                            )
                            SELECT '{signal}' as signal, '{geo_res}' as geo_type, geo_value, '{insert_fill_type}' as fill_method, time_value, val
                            FROM {CONST.PIPELINE_ID}.{to_table_name};
                        """,
                        params={},
                        context=context,
                    )
                    return to_table_name

                make_geo_table_fill >> merge_into_long_table.override(
                    task_id=f"merge_{fill_type}_into_long_table"
                ).partial(geo_res=geo_res, fill_type=fill_type, source_date_str=source_date_str).expand(
                    signal=signal_columns
                )
                make_tables.append(make_geo_table_fill)

            return make_tables

        across_geos.append(extract_geos(from_code, filter_condition, geo_res, source_date_str))


nssp()

if __name__ == "__main__":
    nssp().test()
