"""NSSP (Github) indicator pipeline."""

import copy
import os
from datetime import datetime, timedelta

import pendulum
from airflow.providers.http.hooks.http import HttpHook
from airflow.providers.standard.operators.python import BranchPythonOperator
from airflow.providers.standard.sensors.python import PythonSensor
from airflow.sdk import dag, task_group
from dotenv import load_dotenv

import dags.common.utils.constants as GLOBAL_CONST
import dags.delphi_nssp.utils.constants as CONST
from dags.common.operators.acq_operator import AcquisitionOperator
from dags.common.operators.geomap_operator import GeomapOperator
from dags.common.operators.http_to_s3_operator import HttpToS3Operator
from dags.common.operators.s3_postgres_operator import S3ToPostgresOperator
from dags.common.operators.sql_double_template import SQLExecuteQueryDoubleOperator
from dags.common.task_groups.versioning import make_versioning_tasks
from dags.common.utils.helper_functions import (
    determine_pull_source,
    generate_s3_key,
    get_report_ts_actual,
    get_report_ts_nominal,
)

load_dotenv()

# Required constants, commonly used in most dags
AIRFLOW_HOME = os.environ["AIRFLOW_HOME"]
BASE_SQL_PATH = f"{AIRFLOW_HOME}/include/sql"
RUNTIME_ENVIRONMENT = os.getenv("RUNTIME_ENVIRONMENT")

# connection ids
AWS_S3_BUCKET = os.getenv("AWS_S3_BUCKET")
PG_CONN_ID = "postgres_default"
AWS_CONN_ID = "aws_default"

# unique-ish per dag (some may share constants)
DAG_ID = "nssp_github"
S3_KEY = "{{ ti.xcom_pull(task_ids='generate_s3_key') }}"
GEOS = os.getenv("NSSP_GEOS", "nation,state,hhs,hrr,msa,county,hsa_nci").split(",")
CROSSWALK_VERSION = 20251017
LONG_TABLE_NAME = "nssp_long_{{ ds_nodash }}"
SOURCE_TABLE_NAME = "pull_data_{{ ds_nodash }}"
POKE_INTERVAL_MINUTES = 15
# If "day", then the second report in a day will be treated as a patch. If
# "week", then the second report in a week will be treated as a patch. If
# "hour", then the second report in an hour will be treated as a patch. And so
# on.
DAG_REPORT_CADENCE = "day"

match RUNTIME_ENVIRONMENT:
    case "production" | "staging":
        SCHEDULE = "0 0 * * *"
    case "development":
        SCHEDULE = GLOBAL_CONST.DEVELOPMENT_SCHEDULE_DICT[DAG_ID]
    case "local" | _:
        SCHEDULE = None


@dag(
    dag_id=DAG_ID,
    schedule=SCHEDULE,
    start_date=datetime(2024, 4, 17),
    catchup=False,
    tags=[
        GLOBAL_CONST.TAG_REAL_INDICATOR,
        GLOBAL_CONST.TAG_DEPRECATED,
        "nssp",
    ],
    dagrun_timeout=timedelta(hours=24),
    # TODO: So on deploy, we run into memory issues when all the geo tasks run
    # together. Using max_active_tis_per_dag=1 on GeomapOperator doesn't do
    # enough, since they still run in parallel. This is a blunt way to limit
    # task concurrency. If your local machine has plenty of memory, you may
    # comment this out to speed up DAG execution.
    max_active_tasks=20,
    template_searchpath=[
        f"{BASE_SQL_PATH}/nssp",
        f"{BASE_SQL_PATH}/common",
        f"{BASE_SQL_PATH}/common/versioning",
        f"{BASE_SQL_PATH}/common/geomap",
    ],
    params={**GLOBAL_CONST.VERSIONING_DAG_RUN_PARAMS},
    # TODO: Lower to 1 after env-based scheduling is implemented
    max_active_runs=2,
)
def nssp():
    def check_updates(conn_id, owner, repo, path):
        """
        hits github api for checking latest file update from cdc github repo
        """
        http_hook = HttpHook(http_conn_id=conn_id, method="GET")
        endpoint = f"repos/{owner}/{repo}/commits?path={path}&per_page=1"

        response = http_hook.run(endpoint)
        if response.status_code == 200:
            data = response.json()[0]
            commiter_update_str = data["commit"]["author"]["date"]
            updated_ts = pendulum.parse(commiter_update_str)
            return updated_ts.diff(pendulum.now()).in_minutes() < POKE_INTERVAL_MINUTES
        else:
            return False

    # TODO this solution does not account for race conditions
    check_nssp_updates = PythonSensor(
        task_id=f"check_{DAG_ID}_updates",
        python_callable=check_updates,
        op_kwargs={
            "conn_id": "github_api_default",
            "owner": "CDCgov",
            "repo": "covid19-forecast-hub",
            "path": "auxiliary-data/nssp-raw-data",
        },
        mode="reschedule",
        poke_interval=60 * POKE_INTERVAL_MINUTES,
        timeout=60 * 60 * 24,
        retries=3,
        retry_delay=pendulum.duration(seconds=10),
    )

    create_nssp_table = SQLExecuteQueryDoubleOperator(
        task_id="create_pull_table",
        conn_id=PG_CONN_ID,
        sql="create_and_overwrite_tables.sql",
        params={
            "source": DAG_ID,
            "table_name": SOURCE_TABLE_NAME,
            "columns": CONST.ALL_GITHUB_COLUMNS,
            "runtime_environment": RUNTIME_ENVIRONMENT,
        },
    )

    create_long_table = SQLExecuteQueryDoubleOperator(
        task_id="create_long_table",
        conn_id=PG_CONN_ID,
        sql="create_and_overwrite_tables.sql",
        params={
            "source": DAG_ID,
            "table_name": LONG_TABLE_NAME,
            "columns": {
                "signal": "VARCHAR(255)",
                "geo_type": "VARCHAR(255)",
                "geo_value": "VARCHAR(255)",
                "fill_method": "VARCHAR(255)",
                "time_value": "DATE",
                "val": "DOUBLE PRECISION",
            },
            "runtime_environment": RUNTIME_ENVIRONMENT,
        },
    )

    s3_key = generate_s3_key(DAG_ID, AWS_CONN_ID, AWS_S3_BUCKET)

    determine_pull_method = BranchPythonOperator(
        task_id="determine_pull_method",
        python_callable=determine_pull_source,
        op_kwargs={
            "source": DAG_ID,
            "bucket": AWS_S3_BUCKET,
            "aws_conn_id": AWS_CONN_ID,
            "pull_old_task_id": f"pull_{DAG_ID}_from_s3",
        },
        do_xcom_push=False,
    )

    # This task is only used to cleanup empty tables during backfill, if we
    # encounter a day without an S3 file.
    cleanup_unused_tables = SQLExecuteQueryDoubleOperator(
        task_id="cleanup_unused_tables",
        conn_id=PG_CONN_ID,
        sql=f"""
            DROP TABLE IF EXISTS {DAG_ID}.{LONG_TABLE_NAME};
            DROP TABLE IF EXISTS {DAG_ID}.pull_data_{{{{ ds_nodash }}}};
        """,
    )

    owner = "CDCgov"
    repo = "covid19-forecast-hub"
    path = "auxiliary-data/nssp-raw-data/latest.parquet"
    pull_nssp_from_api = HttpToS3Operator(
        task_id=f"pull_{DAG_ID}_from_api",
        http_conn_id="github_raw_content_default",
        endpoint=f"/{owner}/{repo}/refs/heads/main/{path}",
        response_type="parquet",
        s3_bucket=AWS_S3_BUCKET,
        s3_key=S3_KEY,
        aws_conn_id="aws_default",
        trigger_rule="none_failed_min_one_success",
    )
    pull_nssp_from_s3 = S3ToPostgresOperator(
        task_id=f"pull_{DAG_ID}_from_s3",
        s3_bucket=AWS_S3_BUCKET,
        s3_key=S3_KEY,
        postgres_table_name=f"{DAG_ID}.{SOURCE_TABLE_NAME}",
        schema_types=CONST.ALL_GITHUB_COLUMNS,
        postgres_conn_id=PG_CONN_ID,
        aws_conn_id=AWS_CONN_ID,
        # week_end comes in the format "2022-10-01T00:00:00.000"
        datetime_formats={"%Y-%m-%d": "week_end"},
        mode="truncate",
        truncate_ragged_lines=True,
        trigger_rule="none_failed_min_one_success",
    )
    # TODO: Standardize this across DAGs?
    table_name_normalized = "pull_data_normalized_{{ ds_nodash }}"
    rename_mapping = copy.deepcopy(CONST.GITHUB_SIGNALS_MAP)
    rename_mapping[CONST.DATE_COLUMN_NAME] = "time_value"
    normalize_nssp_table = SQLExecuteQueryDoubleOperator(
        task_id="normalize_nssp_table",
        conn_id=PG_CONN_ID,
        sql="normalize_nssp_github_table.sql",
        params={
            "source": DAG_ID,
            "from_table_name": SOURCE_TABLE_NAME,
            "to_table_name": table_name_normalized,
            "rename_column_mapping": list(rename_mapping.items()),
            "columns_to_check": list(CONST.GITHUB_SIGNALS_MAP.values()),
            "key_columns": CONST.NORMALIZED_KEY_COLUMNS,
            "all_columns": list(CONST.ALL_SOCRATA_COLUMNS.keys()),
        },
    )

    geomapping_tasks = nssp_geomapping_tasks(PG_CONN_ID, table_name_normalized)

    # the final step that loads data into the API; all signal processing Tasks should ultimately chain to this:
    acquisition_task = AcquisitionOperator(
        postgres_conn_id=PG_CONN_ID,
        ssh_conn_id="acquisition_ssh_default",
        cronicle_conn_id="cronicle_default",
        time_type="week",
    )

    (
        s3_key
        >> create_nssp_table
        >> create_long_table
        >> determine_pull_method
        >> [
            pull_nssp_from_api,
            pull_nssp_from_s3,
            check_nssp_updates,
            cleanup_unused_tables,
        ]
    )
    (check_nssp_updates >> pull_nssp_from_api >> pull_nssp_from_s3 >> normalize_nssp_table >> geomapping_tasks)

    # Versioning MVP.
    # 1. Create long table of all the data: signal, week_end, geo_value, fill_method, value. (done above)
    # 2. Setup versioning tables and triggers.
    # 3. Load everything from the single table into the versioned table.
    versioning_tasks = make_versioning_tasks(
        PG_CONN_ID,
        DAG_ID,
        column_types={
            "signal": "VARCHAR(255)",
            "geo_type": "VARCHAR(255)",
            "geo_value": "VARCHAR(255)",
            "fill_method": "VARCHAR(255)",
            "time_value": "DATE",
            "val": "DOUBLE PRECISION",
        },
        primary_keys=["signal", "geo_type", "geo_value", "fill_method", "time_value"],
        source_table_name=LONG_TABLE_NAME,
        report_ts_nominal=get_report_ts_nominal(DAG_REPORT_CADENCE),
        report_ts_actual=get_report_ts_actual(),
        raw_file_name=s3_key,
        value_column="val",
    )

    geomapping_tasks >> versioning_tasks["before"]
    geomapping_tasks >> acquisition_task


@task_group
def nssp_geomapping_tasks(db_conn_id: str, table_name_normalized: str):
    "Geomapping tasks for NSSP."
    # TODO: Our schema isn't consistent. The nation and state tables contain every signal
    # in a single table, but the rest of the geographies have a table for each signal.
    # We should standardize this.

    # Since national-level data is already present in the data, we just need to
    # filter out the state and county data.

    @task_group
    def nation_tasks():
        map_nation_tasks = []
        for signal in CONST.GITHUB_SIGNALS_MAP.values():
            table_name = f"{signal}__nation" + "__{{ ds_nodash }}"
            map_nation = SQLExecuteQueryDoubleOperator(
                task_id=f"extract_{signal}_nation_table",
                conn_id=db_conn_id,
                sql=f"""
                    DROP TABLE IF EXISTS {DAG_ID}.{table_name};
                    CREATE TABLE {DAG_ID}.{table_name} AS
                    SELECT time_value, 'us' as geo_value, {signal} as val
                    FROM {DAG_ID}.{table_name_normalized} data_table
                    WHERE data_table.geography = 'United States'
                    ORDER BY geo_value, time_value DESC;
                """,
                pool="geomap_pool",
            )

            move_to_single_table = SQLExecuteQueryDoubleOperator(
                task_id=f"merge_{signal}_nation",
                conn_id=PG_CONN_ID,
                sql=f"""
                    INSERT INTO {DAG_ID}.{LONG_TABLE_NAME} (
                        signal, geo_type, geo_value, fill_method, time_value, val
                    )
                    SELECT '{signal}' as signal, 'nation' as geo_type, geo_value, 'source' as fill_method, time_value, val
                    FROM {DAG_ID}.{table_name};
                """,
                pool="geomap_pool",
            )
            map_nation >> move_to_single_table
            map_nation_tasks.append(map_nation)
        return map_nation_tasks

    @task_group
    def state_tasks():
        map_state_tasks = []
        for signal in CONST.GITHUB_SIGNALS_MAP.values():
            table_name = f"{signal}__state" + "__{{ ds_nodash }}"
            # The whole point here is just to go from state_name to state (e.g.
            # Texas to TX). It's 1-to-1 mapping, so no aggregation is done.
            map_state = GeomapOperator(
                task_id=f"extract_state_{signal}_table",
                conn_id=db_conn_id,
                rate_like=True,
                missing_fill_ave=False,
                source=DAG_ID,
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
                conn_id=PG_CONN_ID,
                sql=f"""
                    INSERT INTO {DAG_ID}.{LONG_TABLE_NAME} (
                        signal, geo_type, geo_value, fill_method, time_value, val
                    )
                    SELECT '{signal}' as signal, 'state' as geo_type, geo_value, 'source' as fill_method, time_value, val
                    FROM {DAG_ID}.{table_name};
                """,
                pool="geomap_pool",
            )
            map_state >> move_to_single_table
            map_state_tasks.append(map_state)
        return map_state_tasks

    @task_group
    def county_tasks():
        map_county_tasks = []
        for signal in CONST.GITHUB_SIGNALS_MAP.values():
            table_name = f"{signal}__county" + "__{{ ds_nodash }}"
            map_county = SQLExecuteQueryDoubleOperator(
                task_id=f"extract_{signal}_county_table",
                conn_id=db_conn_id,
                sql=f"""
                    DROP TABLE IF EXISTS {DAG_ID}.{table_name};
                    CREATE TABLE {DAG_ID}.{table_name} AS
                    SELECT time_value, data_table.fips as geo_value, {signal} as val
                    FROM {DAG_ID}.{table_name_normalized} data_table
                    WHERE data_table.county != 'All' AND data_table.geography != 'United States'
                    ORDER BY geo_value, time_value DESC;
                """,
                pool="geomap_pool",
            )
            move_to_single_table = SQLExecuteQueryDoubleOperator(
                task_id=f"merge_{signal}_county",
                conn_id=PG_CONN_ID,
                sql=f"""
                    INSERT INTO {DAG_ID}.{LONG_TABLE_NAME} (
                        signal, geo_type, geo_value, fill_method, time_value, val
                    )
                    SELECT '{signal}' as signal, 'county' as geo_type, geo_value, 'source' as fill_method, time_value, val
                    FROM {DAG_ID}.{table_name};
                """,
                pool="geomap_pool",
            )
            map_county >> move_to_single_table
            map_county_tasks.append(map_county)
        return map_county_tasks

    @task_group
    def hsa_nci_tasks():
        map_hsa_nci_tasks = []
        for signal in CONST.GITHUB_SIGNALS_MAP.values():
            table_name = f"{signal}__hsa_nci" + "__{{ ds_nodash }}"
            map_hsa_nci = SQLExecuteQueryDoubleOperator(
                task_id=f"extract_{signal}_hsa_nci_table",
                conn_id=db_conn_id,
                # We use MIN here just to pick a representative value, since all
                # the values in a given HSA-NCI level are the same (the data is
                # reported at the HSA-NCI level). We could use ANY_VALUE, if our
                # Postgres was 16+, it's 12 on our local dev.
                sql=f"""
                    DROP TABLE IF EXISTS {DAG_ID}.{table_name};
                    CREATE TABLE {DAG_ID}.{table_name} AS
                    SELECT time_value, data_table.hsa_nci_id as geo_value, MIN(data_table.{signal}) as val
                    FROM {DAG_ID}.{table_name_normalized} data_table
                    WHERE data_table.hsa_nci_id IS NOT NULL AND data_table.hsa_nci_id != 'All'
                    GROUP BY time_value, geo_value
                    ORDER BY geo_value, time_value DESC;
                """,
                pool="geomap_pool",
            )
            move_to_single_table = SQLExecuteQueryDoubleOperator(
                task_id=f"merge_{signal}_hsa_nci",
                conn_id=PG_CONN_ID,
                sql=f"""
                    INSERT INTO {DAG_ID}.{LONG_TABLE_NAME} (
                        signal, geo_type, geo_value, fill_method, time_value, val
                    )
                    SELECT '{signal}' as signal, 'hsa_nci' as geo_type, geo_value, 'source' as fill_method, time_value, val
                    FROM {DAG_ID}.{table_name};
                """,
                pool="geomap_pool",
            )
            map_hsa_nci >> move_to_single_table
            map_hsa_nci_tasks.append(map_hsa_nci)
        return map_hsa_nci_tasks

    across_geos = nation_tasks() + state_tasks() + county_tasks() + hsa_nci_tasks()
    for geo_res in GEOS:
        # Nation and county are already handled above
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
            for signal in CONST.GITHUB_SIGNALS_MAP.values():

                @task_group(group_id=f"{signal}_tasks")
                def extract_signals():
                    make_tables = []
                    for fill_type in ["zero", "ave"]:
                        to_table_name = f"{signal}_f{fill_type[0]}__{geo_res}" + "__{{ ds_nodash }}"
                        make_geo_table_fill = GeomapOperator(
                            task_id=f"extract_{geo_res}_{signal}_table_fill_{fill_type}",
                            conn_id=db_conn_id,
                            rate_like=True,
                            missing_fill_ave=fill_type == "ave",
                            source=DAG_ID,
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
                            conn_id=PG_CONN_ID,
                            sql=f"""
                                INSERT INTO {DAG_ID}.{LONG_TABLE_NAME} (
                                    signal, geo_type, geo_value, fill_method, time_value, val
                                )
                                SELECT '{signal}' as signal, '{geo_res}' as geo_type, geo_value, '{fill_type}' as fill_method, time_value, val
                                FROM {DAG_ID}.{to_table_name};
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
