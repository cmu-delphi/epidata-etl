"""Restate DAG for the Quartz antigen tests (covid + flu).

Re-aggregates a range of test dates from the accumulated `quartz_raw_records`
table and versions the result at the newest report time in the ledger.

Use it after a drop was ingested out of order (a replay of an old drop, or a
catch-up that ran behind a later ledger row).
Versioning bounds the rows of such a run at the next recorded report time and
restores the earlier value after it, so the open rows no longer agree with the
raw records.
This DAG makes them agree again.

It does not read the stash or the lake, and it does not change
`quartz_raw_records`.
It runs the same aggregate, geomap and signal steps as `quartz_pipeline.py`.
Versioning writes only the rows whose value changed.

The report time is the newest `report_ts_nominal` that `versioning.pipeline_runs`
holds for this pipeline, read immediately before the ingest.
A row that the newest drop wrote is overwritten in place, and an older open row
is closed and replaced.
A later report time (for example the trigger time) would put the next daily
drop out of order.

Do not trigger this DAG while a `quartz` pipeline run is in progress.
A drop that is versioned between the report time lookup and the ingest puts
this run out of order.
"""

from datetime import date, datetime, timedelta
from pathlib import Path

import pendulum
from airflow.sdk import Param, dag, task
from airflow.sdk.exceptions import AirflowFailException

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_quartz.utils.constants as CONST
from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.pipeline.task_groups.versioning import make_versioning_tasks
from dags.common.pipeline.utils.crosswalk import resolve_crosswalk_table_task
from dags.common.pipeline.utils.helper_functions import (
    drop_temp_tables_by_pattern,
    make_create_schema_task,
    run_sql,
)
from dags.delphi_quartz.utils.quartz_tasks import geomap_all_levels, insert_all_signals

SOURCES_BY_KEY = {source.key: source for source in CONST.SOURCES}

DAG_PARAMS = {
    "assay": Param(type="string", enum=sorted(SOURCES_BY_KEY), description="The assay to restate."),
    "start_date": Param(type="string", format="date", description="First test date to restate."),
    "end_date": Param(type="string", format="date", description="Last test date to restate (inclusive)."),
    "userid": Param(type="string", minLength=1, description="Identifies the user who ran the restate."),
    "version_history_comment": GLOBAL_CONST.VERSIONING_DAG_RUN_PARAMS["version_history_comment"],
    "add_versioning_debug_comments": GLOBAL_CONST.VERSIONING_DAG_RUN_PARAMS["add_versioning_debug_comments"],
    GLOBAL_CONST.DROP_TEMP_TABLES_PARAM_KEY: GLOBAL_CONST.DAG_CONTROL_PARAMS[GLOBAL_CONST.DROP_TEMP_TABLES_PARAM_KEY],
}


def restate_dates(start_date: str, end_date: str) -> list[str]:
    """Every test date to re-aggregate for a restate of [start_date, end_date].

    The range is extended by POOL_DAYS - 1 days, because the smoothed value of
    each of those days pools counts from inside the range.
    The last date is also the `smooth_through` bound of the smoothed signal,
    because the extended days can have no raw records of their own.
    """
    first = date.fromisoformat(start_date)
    last = date.fromisoformat(end_date) + timedelta(days=CONST.POOL_DAYS - 1)
    return [(first + timedelta(days=offset)).isoformat() for offset in range((last - first).days + 1)]


def latest_report_ts(
    pg_hook, dag_name: str = CONST.PIPELINE_ID, pipeline_run_schema: str = "versioning"
) -> datetime | None:
    """The newest report_ts_nominal in the ledger for `dag_name`, or None when it has no run.

    Covid and flu share the ledger, and a later row of either assay bounds an
    ingest, so the lookup does not filter by assay.
    """
    return pg_hook.get_first(
        f"SELECT max(report_ts_nominal) FROM {pipeline_run_schema}.pipeline_runs "
        f"WHERE dag_name = '{dag_name}' AND version_table_name = 'main'"
    )[0]


@dag(
    dag_id=f"{CONST.PIPELINE_ID}_restate",
    schedule=None,
    start_date=datetime(2026, 12, 1),
    render_template_as_native_obj=True,
    catchup=False,
    tags=[
        GLOBAL_CONST.TAG_DATA_PIPELINE,
        GLOBAL_CONST.TAG_UNDER_CONSTRUCTION,
        CONST.PIPELINE_ID,
        *[f"{CONST.PIPELINE_ID}_{source.key}" for source in CONST.SOURCES],
    ],
    template_searchpath=[
        f"{GLOBAL_CONST.BASE_SQL_PATH}/quartz",
        f"{GLOBAL_CONST.BASE_SQL_PATH}/common",
        f"{GLOBAL_CONST.BASE_SQL_PATH}/common/versioning",
    ],
    max_active_runs=1,
    default_args=CONST.DEFAULT_ARGS,
    params=DAG_PARAMS,
)
def quartz_restate():
    @task(multiple_outputs=True)
    def resolve_restate_config(**context):
        params = context["params"]
        if params["end_date"] < params["start_date"]:
            raise AirflowFailException(f"end_date {params['end_date']} is before start_date {params['start_date']}.")
        source = SOURCES_BY_KEY[params["assay"]]
        affected_dates = restate_dates(params["start_date"], params["end_date"])

        # Lower case, because Postgres folds table names and the cleanup pattern is case-sensitive.
        run_stamp = pendulum.now("UTC").format(GLOBAL_CONST.TIMESTAMP_FORMAT).lower()
        table_suffix = f"restate_{run_stamp}"
        date_span = f"{params['start_date']}_{params['end_date']}".replace("-", "")
        return {
            "assay": source.key,
            "signal_prefix": source.signal_prefix,
            "affected_dates": affected_dates,
            "smooth_through": affected_dates[-1],
            # Not an S3 key. Versioning reads report_ts_actual from the stamp and stores the name for audit.
            "raw_file_name": f"{CONST.PIPELINE_ID}/restate/{source.key}_{run_stamp}_{date_span}",
            "cleanup_pattern": f"{source.key}_%{table_suffix}",
            "agg_table_name": f"{CONST.PIPELINE_ID}_{source.key}_agg_{table_suffix}",
            "geo_table_names": {
                geo: f"{CONST.PIPELINE_ID}_{source.key}_geo_{geo}_{table_suffix}" for geo in CONST.GEO_LEVELS
            },
            "long_table_name": f"{CONST.PIPELINE_ID}_{source.key}_long_{table_suffix}",
            "drop_temp_tables": params[GLOBAL_CONST.DROP_TEMP_TABLES_PARAM_KEY],
            "versioning_config": {
                **{name: params.get(name, default) for name, default in GLOBAL_CONST.VERSIONING_CONFIG.items()},
                # The restated dates are old, so the lag would trip the freshness monitors.
                "emit_freshness_metric": False,
            },
        }

    config = resolve_restate_config()
    create_schemas = make_create_schema_task(CONST.PIPELINE_ID)
    crosswalk_table_name = resolve_crosswalk_table_task(version_id=CONST.CROSSWALK_VERSION)

    create_long_table = run_sql.override(task_id="create_long_table")(
        Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/common/create_and_overwrite_tables.sql"),
        params={
            "source": CONST.PIPELINE_ID,
            "table_name": config["long_table_name"],
            "columns": CONST.LONG_TABLE_COLUMNS,
            "overwrite": True,
            "primary_keys": CONST.LONG_TABLE_PRIMARY_KEYS,
        },
    )

    aggregate_by_zip = run_sql.override(task_id="aggregate_by_zip")(
        Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/quartz/aggregate_by_zip.sql"),
        params={
            "source": CONST.PIPELINE_ID,
            "to_table_name": config["agg_table_name"],
            "raw_records_table": CONST.RAW_RECORDS_TABLE,
            "assay": config["assay"],
            "affected_dates": config["affected_dates"],
            "age_groups": CONST.AGE_GROUPS,
        },
    )

    geomapped = geomap_all_levels(
        agg_table_name=config["agg_table_name"],
        geo_table_names=config["geo_table_names"],
        crosswalk_table_name=crosswalk_table_name,
    )
    signals_inserted = insert_all_signals(
        geo_table_names=config["geo_table_names"],
        long_table_name=config["long_table_name"],
        signal_prefix=config["signal_prefix"],
        smooth_through=config["smooth_through"],
    )

    @task
    def get_latest_report_ts() -> str:
        latest = latest_report_ts(PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID))
        if latest is None:
            raise AirflowFailException(f"No versioned {CONST.PIPELINE_ID} run exists, so there is nothing to restate.")
        return latest.strftime("%Y-%m-%d %H:%M:%S")

    report_ts = get_latest_report_ts()

    versioning_tasks = make_versioning_tasks(
        PG_CONN_ID=GLOBAL_CONST.PG_CONN_ID,
        DAG_ID=CONST.PIPELINE_ID,
        schema=CONST.VERSIONING_SCHEMA,
        source_table_name=config["long_table_name"],
        report_ts_nominal=report_ts,
        raw_file_name=config["raw_file_name"],
        versioning_config=config["versioning_config"],
    )

    cleanup = drop_temp_tables_by_pattern(
        CONST.PIPELINE_ID, GLOBAL_CONST.PG_CONN_ID, config["drop_temp_tables"], config["cleanup_pattern"]
    )

    config >> create_schemas >> [create_long_table, aggregate_by_zip]
    [create_long_table, aggregate_by_zip] >> geomapped >> signals_inserted >> report_ts
    report_ts >> versioning_tasks["before"] >> versioning_tasks["after"] >> cleanup


quartz_restate()
