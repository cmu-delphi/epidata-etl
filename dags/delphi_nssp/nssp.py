"""indicator pipeline for nssp"""

import os
from datetime import datetime, timedelta
from typing import Literal

from airflow.exceptions import AirflowFailException
from airflow.sdk import Asset, dag, task, task_group
from dotenv import load_dotenv

import dags.common.utils.constants as GLOBAL_CONST
import dags.delphi_nssp.utils.constants as CONST
from dags.common.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.operators.acq_operator import AcquisitionOperator
from dags.common.operators.geomap_operator import GeomapOperator
from dags.common.operators.s3_postgres_operator import S3ToPostgresOperator
from dags.common.operators.sql_double_template import SQLExecuteQueryDoubleOperator
from dags.common.task_groups.versioning import make_versioning_tasks
from dags.common.utils.helper_functions import (
    get_asset,
    get_report_ts_actual,
)
from dags.delphi_nssp.utils.nssp_tasks import merge_into_long_table, normalize_nssp_table

load_dotenv()

# Required constants, commonly used in most dags
AIRFLOW_HOME = os.environ["AIRFLOW_HOME"]
BASE_SQL_PATH = f"{AIRFLOW_HOME}/include/sql"

CROSSWALK_VERSION = 20251017

# If "day", then the second report in a day will be treated as a patch. If
# "week", then the second report in a week will be treated as a patch. If
# "hour", then the second report in an hour will be treated as a patch. And so
# on.
DAG_REPORT_CADENCE = "day"
LONG_TABLE_PRIMARY_KEYS = ["signal", "geo_type", "geo_value", "fill_method", "time_value"]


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
        """Get the current date, either from local context, or from the asset."""
        return get_asset(triggering_asset_events, nssp_asset, "delphi_ts")

    @task(inlets=[nssp_asset])
    def get_table_prefix(triggering_asset_events):
        """Get the data source to use as a prefix (either github or socrata)"""
        table_prefix = get_asset(triggering_asset_events, nssp_asset, "metadata")
        if table_prefix not in CONST.VALID_PREFIXES:
            raise AirflowFailException(f"{table_prefix} isn't one of the allowed prefixes: {CONST.VALID_PREFIXES}")
        return table_prefix

    filename = get_filename()
    delphi_ts = get_delphi_ts()
    source_date_str = get_source_date()
    load_table_prefix = get_table_prefix()

    create_long_table = SQLExecuteQueryDoubleOperator(
        task_id="create_long_table",
        conn_id=CONST.PG_CONN_ID,
        sql="create_and_overwrite_tables.sql",
        params={
            "source": CONST.PIPELINE_ID,
            "table_name": f"{load_table_prefix}_{CONST.LONG_TABLE_NAME}_{source_date_str}",
            "columns": {
                "signal": "VARCHAR(255)",
                "geo_type": "VARCHAR(255)",
                "geo_value": "VARCHAR(255)",
                "fill_method": "VARCHAR(255)",
                "time_value": "DATE",
                "value": "DOUBLE PRECISION",
            },
            "primary_keys": LONG_TABLE_PRIMARY_KEYS,
            "runtime_environment": CONST.RUNTIME_ENVIRONMENT,
        },
    )

    pull_nssp_from_s3 = S3ToPostgresOperator(
        task_id=f"pull_{CONST.PIPELINE_ID}_from_s3",
        s3_bucket=CONST.AWS_S3_BUCKET,
        s3_key=filename,
        postgres_table_name=f"{CONST.PIPELINE_ID}.{load_table_prefix}_{source_date_str}",
        schema_types=None,
        postgres_conn_id=CONST.PG_CONN_ID,
        aws_conn_id=CONST.AWS_CONN_ID,
        mode="create",
        trigger_rule="none_failed_min_one_success",
    )

    @task
    def get_normalized_table_name(load_table_prefix):
        return f"{load_table_prefix}_normalized_{source_date_str}"

    table_name_normalized = get_normalized_table_name(load_table_prefix)

    signal_columns = normalize_nssp_table(
        source_date_str,
        load_table_prefix,
        table_name_normalized,
    )
    geomapping_group = nssp_geomapping_tasks(CONST.PG_CONN_ID, load_table_prefix, source_date_str, signal_columns)

    @task
    def get_acq_name(load_table_prefix):
        if load_table_prefix == CONST.GITHUB_PREFIX:
            return "nssp_github"
        elif load_table_prefix == CONST.SOCRATA_PREFIX:
            return "nssp"

    acq_name = get_acq_name(load_table_prefix)
    # the final step that loads data into the API; all signal processing Tasks should ultimately chain to this and versioning:
    acquisition_task = AcquisitionOperator(
        postgres_conn_id=CONST.PG_CONN_ID,
        ssh_conn_id="acquisition_ssh_default",
        cronicle_conn_id="cronicle_default",
        time_type="week",
        issue_date=source_date_str,
        source=acq_name,
        load_table=f"{CONST.PIPELINE_ID}.{load_table_prefix}_{CONST.LONG_TABLE_NAME}_{source_date_str}",
    )

    source_date_str >> pull_nssp_from_s3
    filename >> pull_nssp_from_s3
    source_date_str >> geomapping_group
    source_date_str >> create_long_table >> pull_nssp_from_s3 >> signal_columns >> geomapping_group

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
            "value": "DOUBLE PRECISION",
        },
        primary_keys=LONG_TABLE_PRIMARY_KEYS,
        source_table_name=f"{load_table_prefix}_{CONST.LONG_TABLE_NAME}_{source_date_str}",
        report_ts_nominal=source_date_str,
        report_ts_actual=get_report_ts_actual(),
        raw_file_name=filename,
        value_column="value",
        triggering_asset=None,
    )

    geomapping_group >> versioning_tasks["before"]
    geomapping_group >> acq_name >> acquisition_task


@task_group
def nssp_geomapping_tasks(db_conn_id: str, load_table_prefix: str, source_date_str: str, signal_columns: list[str]):
    "Geomapping tasks for NSSP."

    # Geographies that are already present just need to be pulled out.
    @task(pool="geomap_pool", map_index_template="{{ geo_res }}   {{ signal }}")
    def extract_present(
        source_date_str, load_table_prefix, geo_res: Literal["nation", "county", "hsa_nci"], signal, **context
    ):
        if geo_res == "nation":
            filter_conditions = "data_table.geography = 'United States'"
            geo_value_col = "'us'"
        elif geo_res == "county":
            filter_conditions = "data_table.county != 'All' AND data_table.geography != 'United States'"
            geo_value_col = "data_table.fips"
        elif geo_res == "hsa_nci":
            filter_conditions = "data_table.hsa_nci_id IS NOT NULL AND data_table.hsa_nci_id != 'All'"
            geo_value_col = "data_table.hsa_nci_id"
        table_name = f"{signal}__{geo_res}__{source_date_str}"
        pg_hook = PostgresHookDelphi(postgres_conn_id=CONST.PG_CONN_ID)
        pg_hook.run_template(
            sql=f"""
                DROP TABLE IF EXISTS {CONST.PIPELINE_ID}.{table_name};
                CREATE TABLE {CONST.PIPELINE_ID}.{table_name} AS
                SELECT time_value, {geo_value_col} as geo_value, MIN({signal}) as val
                FROM {CONST.PIPELINE_ID}.{load_table_prefix}_normalized_{source_date_str} data_table
                WHERE {filter_conditions}
                GROUP BY time_value, geo_value
                ORDER BY geo_value, time_value DESC;
            """,
            params={},
            context=context,
        )
        return table_name

    present_geo_tables = extract_present.partial(
        source_date_str=source_date_str,
        load_table_prefix=load_table_prefix,
    ).expand(signal=signal_columns, geo_res=CONST.EXTRACT_ONLY_GEOS)

    # Merge into a single table for versioning and acquisition.
    merged_present_geos = (
        merge_into_long_table.override(task_id="merge_present_into_long_table")
        .partial(
            source_date_str=source_date_str,
            fill_type="",
            load_table_prefix=load_table_prefix,
        )
        .expand(signal=signal_columns, geo_res=CONST.EXTRACT_ONLY_GEOS)
    )

    present_geo_tables >> merged_present_geos

    # next we geomap the geographies not present in the normalized table
    mapped_geos = list(set(CONST.GEOS) - set(CONST.EXTRACT_ONLY_GEOS))

    # this task is needed to construct argument groups into the GeomapOperator,
    # since it can't handle any modification to arguments
    @task(pool="geomap_pool", map_index_template="{{ geo_res}}   {{ signal }}   {{ fill_type }}")
    def get_geo_table_kwargs(geo_res, signal, fill_type, source_date_str):
        if geo_res in ["state", "hhs"]:
            from_code = "state_name"
            filter_conditions = "data_table.county = 'All' AND data_table.geography != 'United States'"
            from_geo_col = "geography"
        else:
            from_code = "county"
            filter_conditions = "data_table.county != 'All' AND data_table.geography != 'United States'"
            from_geo_col = "fips"
        return {
            "to_table_name": f"{signal}_f{fill_type[0]}__{geo_res}__{source_date_str}",
            "data_col": signal,
            "filter_conditions": filter_conditions,
            "from_code": from_code,
            "from_geo_col": from_geo_col,
            "missing_fill_ave": fill_type == "ave",
            "to_code": geo_res,
        }

    fill_types = ["zero", "ave"]
    geo_table_kwargs = get_geo_table_kwargs.partial(source_date_str=source_date_str).expand(
        signal=signal_columns,
        geo_res=mapped_geos,
        fill_type=fill_types,
    )

    @task
    def get_normalized_table_name(load_table_prefix, source_date_str):
        return f"{load_table_prefix}_normalized_{source_date_str}"

    normalized_table_name = get_normalized_table_name(load_table_prefix, source_date_str)
    make_geo_table_fill = GeomapOperator.partial(
        task_id=f"geomap_table",
        conn_id=db_conn_id,
        rate_like=True,
        source=CONST.PIPELINE_ID,
        from_table_name=f"{normalized_table_name}",
        group_by_cols=["time_value"],
        crosswalk_version_id=CROSSWALK_VERSION,
        pool="geomap_pool",
        map_index_template="{{ task.params['to_table_name'] }}",
    ).expand_kwargs(geo_table_kwargs)

    (
        normalized_table_name
        >> make_geo_table_fill
        >> merge_into_long_table.override(task_id=f"merge_geomapped_into_long_table")
        .partial(
            source_date_str=source_date_str,
            load_table_prefix=load_table_prefix,
        )
        .expand(
            signal=signal_columns,
            geo_res=mapped_geos,
            fill_type=fill_types,
        )
    )


nssp()

if __name__ == "__main__":
    nssp().test()
