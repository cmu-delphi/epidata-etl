"""Starter code for future dags."""

import os

import pendulum
import structlog
from airflow.providers.standard.operators.python import BranchPythonOperator
from airflow.providers.standard.sensors.python import PythonSensor
from airflow.sdk import chain, dag, task
from airflow.timetables.events import EventsTimetable

import dags.common.utils.constants as GLOBAL_CONST
import dags.delphi_google_symptoms.utils.constants as CONST
from dags.common.operators.acq_operator import AcquisitionOperator
from dags.common.operators.bigquery_to_s3_operator import BigQueryToS3Operator
from dags.common.operators.geomap_operator import GeomapOperator
from dags.common.operators.s3_postgres_operator import S3ToPostgresOperator
from dags.common.operators.sql_double_template import SQLExecuteQueryDoubleOperator
from dags.common.utils.helper_functions import determine_pull_source, generate_s3_key

# Required constants, commonly used in most dags
AWS_S3_BUCKET = os.getenv("AWS_S3_BUCKET", "localdev")

# connection id
PG_CONN_ID = "postgres_default"
AWS_CONN_ID = "aws_default"
GCP_CONN_ID = "gcp_conn_default"

# unique-ish per dag
DAG_ID = "google_symptoms"
GEO_LEVEL_TO_BQ_TABLES = {"state": "symptom_search_sub_region_1_daily", "county": "symptom_search_sub_region_2_daily"}

GEOS = os.getenv("GOOGLE_SYMPTOMS_GEOS", "county,msa,hrr,hhs,state,nation").split(",")
# These give a "to_code": "from_code" map.
GEO_AGG_LEVELS = {geo: "state" if geo in ("nation", "hhs", "state") else "county" for geo in GEOS}

CROSSWALK_VERSION = 20251017
S3_PREFIX = f"{DAG_ID}/{'{{ ds_nodash }}'}"

RUNTIME_ENVIRONMENT = os.getenv("RUNTIME_ENVIRONMENT", "local")
SCHEDULE_OVERRIDE = os.getenv("GOOGLE_SYMPTOMS_ASSET_SCHEDULE", None)
match RUNTIME_ENVIRONMENT:
    case "production" | "staging":
        # We generally want production and staging to run either continuously or
        # at some regular schedule.
        SCHEDULE = SCHEDULE_OVERRIDE or "15 0 * * *"
    case "development" | "local" | _:
        # In development, we want to run only on manual runs, so we set the schedule to a single date.
        # In local, just modify this variable to get the desired schedule.
        SCHEDULE = SCHEDULE_OVERRIDE or EventsTimetable(
            event_dates=[pendulum.from_format("2024-09-13T12:00:00", "YYYY-MM-DDTHH:mm:ss")]
        )


@dag(
    dag_id=DAG_ID,
    # TODO: Switch to "15 20 * * *" after data compare #361
    schedule=SCHEDULE,
    start_date=pendulum.datetime(2017, 8, 15, tz="America/New_York"),
    catchup=False,
    tags=[GLOBAL_CONST.TAG_REAL_INDICATOR, GLOBAL_CONST.TAG_DEPRECATED],
    template_searchpath=[
        f"{GLOBAL_CONST.BASE_SQL_PATH}/google_symptoms",
        f"{GLOBAL_CONST.BASE_SQL_PATH}/common",
        f"{GLOBAL_CONST.BASE_SQL_PATH}/common/geomap",
    ],
    max_active_runs=1,
)
def google_symptoms():
    def check_dataset_updates(table_suffix):
        from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook

        logger = structlog.get_logger("airflow.task")
        now = pendulum.now(tz="UTC")
        bq_hook = BigQueryHook(gcp_conn_id="gcp_conn_default", use_legacy_sql=False)
        dataset = bq_hook.get_dataset(dataset_id="covid19_symptom_search", project_id="bigquery-public-data")
        table_ref = dataset.table(table_suffix)
        client = bq_hook.get_client()
        table = client.get_table(table_ref)
        last_modified = pendulum.instance(table.modified)
        logger.info("Dataset last modified timestamp: ", last_modified=last_modified, tz="UTC")
        logger.info("Current time timestamp: ", now=now, tz="UTC")
        return now.diff(last_modified).in_hours() < 24

    @task
    def query_dates(**context):
        """
        Produce date range to retrieve data.

        Calculate start of date range as a static offset from the end date.
        Pad date range by an additional `PAD_DAYS` days before the earliest date to
        produce data for calculating smoothed estimates.

        Parameters
        ----------
        context: The ``context`` object that can be made available as the first
        argument to the function used for computing an op or asset.

        Returns
        -------
        List[date, date]
        """
        export_end_date = pendulum.from_format(context["ds_nodash"], "YYYYMMDD")

        start_date = export_end_date.subtract(days=CONST.NUM_EXPORT_DAYS + CONST.PAD_DAYS - 1)
        query_date_dict = {
            "start_date": start_date.format("YYYY-MM-DD"),
            "end_date": export_end_date.format("YYYY-MM-DD"),
        }

        return query_date_dict

    get_dates = query_dates()

    # Turns out that Postgres schema creation can have race conditions, so do it
    # first (outside parallel tasks). See
    # https://stackoverflow.com/questions/29900845/create-schema-if-not-exists-raises-duplicate-key-error
    create_schema = SQLExecuteQueryDoubleOperator(
        task_id=f"create_{DAG_ID}_schema",
        conn_id="postgres_default",
        sql=f"""
            CREATE SCHEMA IF NOT EXISTS {DAG_ID};
        """,
    )

    # Pull data from API or file to Postgres. Create symptom set indicators.
    normalize_tasks = []
    for geo_level, table_suffix in GEO_LEVEL_TO_BQ_TABLES.items():
        s3_key = generate_s3_key.override(task_id=f"generate_s3_key_for_{geo_level}")(
            DAG_ID, AWS_CONN_ID, AWS_S3_BUCKET, file_prefix=geo_level
        )

        determine_pull_method = BranchPythonOperator(
            task_id=f"determine_pull_method_for_{geo_level}",
            python_callable=determine_pull_source,
            op_kwargs={
                "source": f"{geo_level}_{DAG_ID}",
                "bucket": os.getenv("AWS_S3_BUCKET", "localdev"),
                "aws_conn_id": AWS_CONN_ID,
                "pull_old_task_id": f"create_{geo_level}_source_table",
                "pull_fresh_task_id": f"pull_{geo_level}_{DAG_ID}_from_api",
            },
        )

        create_source_table = SQLExecuteQueryDoubleOperator(
            task_id=f"create_{geo_level}_source_table",
            conn_id=PG_CONN_ID,
            sql="create_and_overwrite_tables.sql",
            params={
                "table_name": f"{geo_level}" + "_{{ ds_nodash }}",
                "columns": CONST.SOURCE_META_SYMPTOM_COLTYPES,
                "source": DAG_ID,
                "runtime_environment": RUNTIME_ENVIRONMENT,
            },
            trigger_rule="none_failed_min_one_success",
        )

        check_google_symptoms_updates = PythonSensor(
            task_id=f"check_{geo_level}_{DAG_ID}_updates",
            python_callable=check_dataset_updates,
            op_kwargs={"table_suffix": table_suffix},
            mode="reschedule",
            exponential_backoff=False,
            poke_interval=60 * 15,  # retry after 15 minutes
            timeout=60 * 60 * 2,  # fail after trying for 2 hours
        )

        pull_google_symptoms_from_api = BigQueryToS3Operator(
            task_id=f"pull_{geo_level}_{DAG_ID}_from_api",
            aws_conn_id=AWS_CONN_ID,
            gcp_conn_id=GCP_CONN_ID,
            bigquery_sql="pull_from_bigquery.sql",
            # TODO decide what date to use in filename, query date or pulled date
            s3_bucket=AWS_S3_BUCKET,
            s3_key="{{ ti.xcom_pull(task_ids='generate_s3_key_for_" + geo_level + "') }}",
            params={
                "symptom_cols": ", ".join(list(CONST.SYMPTOM_COLTYPES.keys())),
                "table_suffix": table_suffix,
            },
            trigger_rule="none_failed_min_one_success",
        )

        pull_google_symptoms_from_file = S3ToPostgresOperator(
            task_id=f"pull_{geo_level}_{DAG_ID}_from_file",
            aws_conn_id=AWS_CONN_ID,
            postgres_conn_id=PG_CONN_ID,
            s3_bucket=AWS_S3_BUCKET,
            s3_key="{{ ti.xcom_pull(task_ids='generate_s3_key_for_" + geo_level + "') }}",
            postgres_table_name=f"{DAG_ID}.{geo_level}_{'{{ ds_nodash }}'}",
            schema_types=CONST.SOURCE_META_SYMPTOM_COLTYPES,
            mode="create" if RUNTIME_ENVIRONMENT in ["production", "staging"] else "drop-create",
            trigger_rule="none_failed_min_one_success",
        )

        create_normalized_table = SQLExecuteQueryDoubleOperator(
            task_id=f"create_{geo_level}_normalized_table",
            conn_id=PG_CONN_ID,
            sql="create_and_overwrite_tables.sql",
            params={
                "table_name": f"processed_{geo_level}_{'{{ ds_nodash }}'}",
                "columns": CONST.DB_META_SSET_COLTYPES,
                "source": DAG_ID,
                "runtime_environment": RUNTIME_ENVIRONMENT,
            },
            trigger_rule="none_failed_min_one_success",
        )

        normalize_source_table = SQLExecuteQueryDoubleOperator(
            task_id=f"normalize_{geo_level}_table",
            conn_id=PG_CONN_ID,
            sql="normalize_google_symptoms_table.sql",
            params={
                "source_table_name": f"{geo_level}_{'{{ ds_nodash }}'}",
                "result_table_name": f"processed_{geo_level}_{'{{ ds_nodash }}'}",
                "columns": CONST.DB_META_SSET_COLTYPES,
                "source": DAG_ID,
                "signal_mapping": CONST.SYMPTOM_SETS_LONG,
                "base_column_mapping": CONST.SOURCE_TO_DB_META_NAMES,
            },
        )

        (
            create_schema
            >> get_dates
            >> s3_key
            >> determine_pull_method
            >> [check_google_symptoms_updates, pull_google_symptoms_from_api, create_source_table]
        )

        (
            check_google_symptoms_updates
            >> pull_google_symptoms_from_api
            >> create_source_table
            >> pull_google_symptoms_from_file
            >> create_normalized_table
            >> normalize_source_table
        )

        normalize_tasks.append(normalize_source_table)

    @task
    def synchronize():
        pass

    finish_normalize_tasks = synchronize()
    chain(normalize_tasks, finish_normalize_tasks)

    # the final step that loads data into the API; all signal processing Tasks should ultimately chain to this:
    acquisition_task = AcquisitionOperator(
        postgres_conn_id=PG_CONN_ID, ssh_conn_id="acquisition_ssh_default", cronicle_conn_id="cronicle_default"
    )

    # Transformations.
    for to_code, from_code in GEO_AGG_LEVELS.items():
        # Geo aggregation.
        # TODO: This is an MVP of geo aggregation. All the table management stuff is
        # getting pretty messy. Not to mention that aggregated geo levels split
        # into fill_zero and fill_ave, whereas the geo levels delivered by the
        # source are not split. This causes a naming inconsistency and hard to
        # handle in a single loop.

        for signal in CONST.SYMPTOM_SETS_LONG.keys():
            task_id = f"geomap_{to_code}_{signal}"
            from_table_name = f"processed_{from_code}_{'{{ ds_nodash }}'}"
            no_mapping = (from_code == "state" and to_code == "state") or (
                from_code == "county" and to_code == "county"
            )
            geo_mapped_table_name = ""
            smoothed_table_name = ""
            if no_mapping:
                # This is the simple case, where we just need to move the data
                # from one table to another.
                geo_mapped_table_name = f"{signal}_raw_search__{to_code}__{'{{ ds_nodash }}'}"
                smoothed_table_name = f"{signal}_smoothed_search__{to_code}__{'{{ ds_nodash }}'}"
                geomap_task = SQLExecuteQueryDoubleOperator(
                    task_id=task_id,
                    conn_id=PG_CONN_ID,
                    sql=f"""
                        DROP TABLE IF EXISTS {DAG_ID}.{geo_mapped_table_name};
                        CREATE TABLE {DAG_ID}.{geo_mapped_table_name} AS
                        SELECT
                            geo_value,
                            time_value,
                            {signal} as val
                        FROM {DAG_ID}.{from_table_name}
                        ORDER BY geo_value, time_value DESC;
                    """,
                )
            else:
                geo_mapped_table_name = f"{signal}_raw_search_fa__{to_code}__{'{{ ds_nodash }}'}"
                smoothed_table_name = f"{signal}_smoothed_search_fa__{to_code}__{'{{ ds_nodash }}'}"
                geomap_task = GeomapOperator(
                    task_id=task_id,
                    conn_id=PG_CONN_ID,
                    rate_like=True,
                    missing_fill_ave=True,
                    source=DAG_ID,
                    from_table_name=from_table_name,
                    to_table_name=geo_mapped_table_name,
                    from_code="state" if from_code == "state" else "county",
                    to_code=to_code,
                    data_col=signal,
                    group_by_cols=["time_value"],
                    from_geo_col="geo_value",
                    crosswalk_version_id=CROSSWALK_VERSION,
                    pool="postgres_pool",
                )

            calculate_seven_day_avg = SQLExecuteQueryDoubleOperator(
                task_id=f"calculate_seven_day_avg_{to_code}_{signal}",
                conn_id=PG_CONN_ID,
                sql="calculate_seven_day_avg.sql",
                params={
                    "source_table_name": geo_mapped_table_name,
                    "result_table_name": smoothed_table_name,
                    "signal_col": "val",
                    "smoothed_col": "val",
                    "source": DAG_ID,
                    "fill_type": None if no_mapping else "fa",
                },
            )

            (finish_normalize_tasks >> geomap_task >> calculate_seven_day_avg >> acquisition_task)


google_symptoms()

if __name__ == "__main__":
    google_symptoms().test()
