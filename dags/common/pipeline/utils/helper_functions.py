"""module for commonly used functions"""

from pathlib import Path
from typing import Optional

import pendulum
import structlog
from airflow.sdk import task
from pendulum.tz import Timezone

import dags.common.core.constants as GLOBAL_CONST

logger = structlog.get_logger("airflow.task")


@task
def get_report_ts_nominal(resolution: str, format: str, tz: Timezone = Timezone("UTC"), **context):  # pragma: no cover
    """Get the nominal timestamp for the report.

    Should be approximately the logical date, but rounded to the DAG-appropriate
    resolution, i.e. for daily DAGs, round it to the start of the day, for hourly
    DAGs, round it to the start of the hour, for weekly DAGs, round it to the
    start of the week, etc.
    """

    parsed = pendulum.from_format(context["ts"], format, tz=tz)
    return parsed.start_of(resolution).to_datetime_string()


@task
def get_report_ts_actual(tz: Timezone = Timezone("UTC"), **context):  # noqa: ARG001  # pragma: no cover
    """Get the actual timestamp for the report.

    Should generally be the timestamp of the pipeline run.
    """
    return pendulum.now(tz=tz).to_datetime_string()


@task
def run_sql(
    sql: str | Path, params: dict, postgres_conn_id: str = GLOBAL_CONST.PG_CONN_ID, **context
):  # pragma: no cover
    from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi

    pg_hook = PostgresHookDelphi(postgres_conn_id=postgres_conn_id)
    pg_hook.run_template(sql=sql, params=params, context=context)


_NO_DEFAULT = object()


def get_asset_metadata_value(
    triggering_asset_events, asset_obj, metadata_key, default=_NO_DEFAULT
) -> dict:  # pragma: no cover
    """Adding default warnings and potentially other processing to getting asset info."""
    asset_event = triggering_asset_events[asset_obj]
    if len(asset_event) == 0:
        raise ValueError(
            f"There are no events for this asset, {asset_obj}. Run the dag that generates this asset or manually add one."
        )
    if len(asset_event) > 1:
        print(f"Asset events dump: {[e.extra for e in asset_event]}")
        raise ValueError(
            f"""The number of Asset events in the object is {len(asset_event)}.
            We really shouldn't have more than one.
            If you're seeing this, you're likely generating Asset Events too fast for the downstream pipeline
            and Airflow is grouping them together.
            See: https://github.com/apache/airflow/issues/56750.
            We generally avoid this by adding a small throttle (one second is usually enough), but also by
            increasing max_active_tasks to 1000 (to make sure there is always at least one slot open for the
            next event).
            """
        )

    value = asset_event[-1].extra.get(metadata_key, default)
    # The user didn't supply a default, but the key is missing, so error.
    if value is _NO_DEFAULT:
        raise KeyError(f"Metadata key '{metadata_key}' not found in asset event.")
    return value


def get_asset_metadata(triggering_asset_events, asset_obj) -> dict:  # pragma: no cover
    """Adding default warnings and potentially other processing to getting asset info."""
    asset_event = triggering_asset_events[asset_obj]
    if len(asset_event) == 0:
        raise ValueError(
            f"There are no events for this asset, {asset_obj}. Run the dag that generates this asset or manually add one."
        )
    if len(asset_event) > 1:
        print(f"Asset events dump: {[e.extra for e in asset_event]}")
        raise ValueError(
            f"""The number of Asset events in the object is {len(asset_event)}.
            We really shouldn't have more than one.
            If you're seeing this, you're likely generating Asset Events too fast for the downstream pipeline
            and Airflow is grouping them together.
            See: https://github.com/apache/airflow/issues/56750.
            We generally avoid this by adding a small throttle (one second is usually enough), but also by
            increasing max_active_tasks to 1000 (to make sure there is always at least one slot open for the
            next event).
            """
        )
    return asset_event[-1].extra


def print_asset_metadata(triggering_asset_events, asset_obj, asset_index: int = -1):  # pragma: no cover
    """print the metadata of the asset.

    Parameters
    ----------
    triggering_asset_events: the context argument from a task of the same name
    asset_obj: the asset as constructed by `Asset(asset_name)`
    asset_index: for each asset, triggering_asset_events records all of the
        events that happen leading up to this trigger. E.g. If a DAG depends on
        assets A AND B, and A triggers 3 times before B does, for asset A,
        `asset_index` indexes the 3 different events.
    """
    logger.debug("asset metadata")
    asset_event = triggering_asset_events[asset_obj][asset_index]
    logger.debug(f"    source_dag_id: {asset_event.source_dag_id}")
    logger.debug(f"    source_id: {asset_event.source_task_id}")
    logger.debug(f"    runtime: {pendulum.instance(asset_event.timestamp).format(GLOBAL_CONST.TIMESTAMP_FORMAT)}")
    for name, item in asset_event.extra.items():
        logger.debug(f"    {name}: {item}")


def resolve_config_bundle(bundle, triggering_asset_events, asset_obj, context):  # pragma: no cover
    """Resolve a `{name: default}` bundle against asset metadata, DAG context params, and defaults.

    Precedence: asset event extra → context["params"] → bundle default.
    """
    resolved = {}
    for name, default in bundle.items():
        value = get_asset_metadata_value(triggering_asset_events, asset_obj, name, default=default)
        if value is _NO_DEFAULT:
            value = context["params"].get(name, default)
        resolved[name] = value
    return resolved


def resolve_ma_params(
    source_date_format: str,
    window_size: int,
    source_reporting_cadence: str,
    min_required_values: Optional[int] = None,
    padding_value: Optional[int] = None,
):
    """
    Build moving average parameter dict from time unit configuration.

    Also handles cases where a source's date format and reporting cadence differ —
    e.g. a source may use a daily date format (YYYYMMDD) but report weekly,
    monthly, or quarterly data.

    Args:
        source_date_format: The date format of the source data (e.g. "day" for
            YYYYMMDD, "week" for ISO week).
        window_size: Numeric size of the lookback window. Converted to a
            human-readable interval string (e.g. 7 -> "6 days").
        source_reporting_cadence: The actual reporting cadence of the source — one of "day",
            "week", "month", "quarter", or "year".
        min_required_values: Minimum data points to compute MA. Defaults to 5
            for daily cadence, 1 otherwise.
        padding_value: Optional padding for missing data points.

    Returns:
        Dict with keys: lookback_interval, date_interval, min_required_values,
        and optionally padding_value (all intervals as strings).
    """
    if source_date_format != "day":
        raise NotImplementedError("Conversion from non-day format is not supported")

    lookback_value = window_size - 1

    UNIT_TO_DAYS = {
        "day": 1,
        "week": 7,
        "month": 30,
        "quarter": 91,
        "year": 365,
    }

    if min_required_values is None:
        if source_reporting_cadence == "day":
            min_required_values = 5
        else:
            # tolerate 1 data point missing
            min_required_values = lookback_value - 1

    ma_params = {
        "lookback_interval": f"{lookback_value * UNIT_TO_DAYS[source_date_format]} days",
        "date_interval": f"{UNIT_TO_DAYS[source_date_format]} days",
        "min_required_values": min_required_values,
    }

    if padding_value is not None:
        ma_params["padding_value"] = f"{padding_value}"

    if source_date_format == "day" and source_reporting_cadence != "day":
        ma_params["date_interval"] = f"{UNIT_TO_DAYS[source_reporting_cadence]} days"
        ma_params["lookback_interval"] = f"{lookback_value} {source_reporting_cadence}"

    return ma_params


def make_create_schema_task(
    pipeline_id: str,
    versioning_schema: str | None = "versioning",
    postgres_conn_id: str = GLOBAL_CONST.PG_CONN_ID,
):
    """Return a task that ensures the pipeline's schemas exist before any DB work.

    This is a factory (not itself a @task): it returns a configured run_sql task.
    create_schemas.sql checks whether the schemas already exist first and only takes
    pg_advisory_xact_lock when one is missing, so the common (already-created) case
    skips the global lock entirely while concurrent DDL races are still avoided.
    """
    return run_sql.override(task_id="create_schemas")(
        sql=Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/common/create_schemas.sql"),
        params={"pipeline_id": pipeline_id, "versioning_schema": versioning_schema},
        postgres_conn_id=postgres_conn_id,
    )


@task(trigger_rule="none_failed_min_one_success")
def drop_temp_tables_by_pattern(pipeline_id: str, pg_conn_id: str, cleanup: bool, pattern: str):
    """Drop temp tables in `pipeline_id` schema whose names contain `pattern`."""
    if not cleanup:
        return
    from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi

    pg_hook = PostgresHookDelphi(postgres_conn_id=pg_conn_id)
    rows = pg_hook.get_records(
        f"SELECT tablename FROM pg_tables WHERE schemaname = '{pipeline_id}' AND tablename LIKE '%{pattern}%'"
    )
    tables = [row[0] for row in rows]
    print(f"Found {len(tables)} temp tables matching '{pattern}'.")
    print(f"Cleaning up {len(tables)} temp tables.")
    for table_name in tables:
        pg_hook.run_locked(
            check_sql=f"SELECT 1 WHERE to_regclass('{pipeline_id}.{table_name}') IS NULL",
            ddl_sql=f"""
                SELECT pg_advisory_xact_lock(hashtext('drop_table:{pipeline_id}.{table_name}'));
                DROP TABLE IF EXISTS {pipeline_id}.{table_name} CASCADE
            """,
            name=f"drop {pipeline_id}.{table_name}",
        )
