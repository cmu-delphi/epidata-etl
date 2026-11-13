"various sub-tasks for nhsn"

from pathlib import Path
from typing import Literal

import structlog
from airflow.sdk import task

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_nhsn.utils.constants as CONST
from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.pipeline.operators.geomap_operator import run_geomap
from dags.common.pipeline.utils.derived import fill_method_for_geo, is_derived_geo, sql_bool
from dags.common.pipeline.utils.helper_functions import get_table_columns, log_rows, log_signal_breakdown


@task
def normalize_nhsn_table(file_ts, load_table_prefix, table_name_normalized, **context) -> list[str]:
    """Convert from load table to normalized signal table in the database."""
    from_table_name = f"{load_table_prefix}_{file_ts}"
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    present_columns = get_table_columns(pg_hook, from_table_name, CONST.PIPELINE_ID)

    present_col_map = [(src, pg_type, target) for src, pg_type, target, _ in CONST.COLUMN_MAP if src in present_columns]
    pg_hook.run_template(
        sql=Path("include/sql/nhsn/normalize_nhsn_table.sql"),
        params={
            "source": CONST.PIPELINE_ID,
            "from_table_name": from_table_name,
            "to_table_name": table_name_normalized,
            "column_map": present_col_map,
        },
        context=context,
    )
    # pull_nhsn_from_s3 is a shared S3ToPostgresOperator we don't modify, so
    # log the raw table's count here, at the start of the next pg_hook task.
    log_rows(pg_hook, CONST.PIPELINE_ID, from_table_name, step="raw_loaded")
    log_rows(pg_hook, CONST.PIPELINE_ID, table_name_normalized, step="normalized")
    exclude_cols = {"time_value", "geo_value"}
    normalized_columns = get_table_columns(pg_hook, table_name_normalized, CONST.PIPELINE_ID)
    return [col for col in normalized_columns if col not in exclude_cols]


@task(pool="postgres_pool")
def nhsn_geomapping(
    load_table_prefix: str, file_ts: str, signals: list[str], geos, crosswalk_table_name: str, **context
):
    """Extract geographies already present and map to those which aren't."""
    logger = structlog.get_logger("airflow.task")
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    normalized_table_name = f"{load_table_prefix}_normalized_{file_ts}"
    # One staging table reused across the signal/geo loop (each iteration
    # drop-creates it, then merges it into the long table). It must carry
    # load_table_prefix: main and prelim files share file_ts, so unprefixed
    # names let concurrent runs clobber each other. Per-signal names like
    # {signal}__{geo}__{file_ts} also overflowed Postgres' 63-char identifier
    # limit for the census geos, silently truncating away the file_ts.
    staging_table_name = f"{load_table_prefix}_geomap_staging_{file_ts}"

    rate_like_map = {target: rl for _, _, target, rl in CONST.COLUMN_MAP}
    for geo_res in geos:
        for signal in signals:
            logger.debug(f"{geo_res}  {signal}")
            if geo_res in CONST.EXTRACT_ONLY_GEOS:
                extract_present(staging_table_name, file_ts, load_table_prefix, geo_res, signal, **context)
            elif "_chg_pct_" in signal:
                # columns representing a week over week percent change
                # these represent something significantly weirder when
                # aggregated (average percent change, vs percent change in the
                # average), so we won't report that
                continue
            else:
                run_geomap(
                    pg_hook=pg_hook,
                    context=context,
                    source=CONST.PIPELINE_ID,
                    rate_like=rate_like_map[signal],
                    missing_fill_ave=True,
                    from_table_name=normalized_table_name,
                    to_table_name=staging_table_name,
                    from_code="state",
                    to_code=geo_res,
                    data_col=signal,
                    group_by_cols=["time_value"],
                    crosswalk_table_name=crosswalk_table_name,
                    filter_conditions="data_table.geo_value NOT IN ('us','usa') AND data_table.geo_value NOT LIKE '%region%'",
                )
            merge_nhsn_into_long_table(
                staging_table_name,
                signal,
                geo_res,
                load_table_prefix,
                file_ts,
                **context,
            )

    # staging_table_name is truncated by every merge call, so per-(geo,signal)
    # counts can't be read from it afterwards. The long table's (geo_type,
    # signal) breakdown recovers the same information: one row group per merge.
    long_table = f"{load_table_prefix}_{CONST.LONG_TABLE_NAME}_{file_ts}"
    log_signal_breakdown(pg_hook, CONST.PIPELINE_ID, long_table, step="geomapped")
    # Each geo must carry exactly one label: 'source' iff the source reports it.
    for geo_type, fill_method in pg_hook.get_records(
        f"SELECT DISTINCT geo_type, fill_method FROM {CONST.PIPELINE_ID}.{long_table}"
    ):
        if (fill_method == "source") != (geo_type in CONST.SOURCE_GEOS):
            raise ValueError(f"unexpected fill_method {fill_method!r} for geo_type {geo_type!r}")
    log_rows(pg_hook, CONST.PIPELINE_ID, long_table, step="long_total")


def extract_present(
    table_name, file_ts, load_table_prefix, geo_res: Literal["state", "nation", "hhs"], signal, **context
):
    if geo_res == "nation":
        filter_conditions = "geo_value in ('us','usa')"
        geo_value_col = "'us'"  # Relabel to 'us' for consistency.
    elif geo_res == "state":
        filter_conditions = "geo_value not in ('us','usa') AND geo_value NOT LIKE '%region%'"
        geo_value_col = "geo_value"
    elif geo_res == "hhs":
        filter_conditions = "geo_value not in ('us','usa') AND geo_value LIKE '%region%'"
        geo_value_col = "REPLACE(geo_value, 'region ', '')"  # Relabel to just the region code.
    else:
        raise ValueError(f"non-supported geo_res {geo_res}")
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    pg_hook.run_template(
        sql=f"""
            DROP TABLE IF EXISTS {CONST.PIPELINE_ID}.{table_name};
            CREATE TABLE {CONST.PIPELINE_ID}.{table_name} AS
            SELECT time_value, {geo_value_col} as geo_value, MIN({signal}) as value
            FROM {CONST.PIPELINE_ID}.{load_table_prefix}_normalized_{file_ts} data_table
            WHERE {filter_conditions}
            GROUP BY time_value, geo_value
            ORDER BY geo_value, time_value DESC;
        """,
        params={},
        context=context,
    )
    return table_name


def merge_nhsn_into_long_table(from_table_name, signal, geo_res, load_table_prefix, file_ts, **context):
    # Source geos pass through as reported. The other geos come from run_geomap
    # with missing_fill_ave=True, so missing states are imputed with the local average.
    insert_fill_type = fill_method_for_geo(geo_res, CONST.SOURCE_GEOS)
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    pg_hook.run_template(
        sql=f"""
            INSERT INTO {CONST.PIPELINE_ID}.{load_table_prefix}_{CONST.LONG_TABLE_NAME}_{file_ts} (
                signal, geo_type, geo_value, fill_method, delphi_derived, time_value, value
            )
            SELECT '{signal}' as signal, '{geo_res}' as geo_type, geo_value, '{insert_fill_type}' as fill_method, {sql_bool(is_derived_geo(geo_res, CONST.SOURCE_GEOS))} as delphi_derived, time_value, value
            FROM {CONST.PIPELINE_ID}.{from_table_name};
            TRUNCATE TABLE {CONST.PIPELINE_ID}.{from_table_name};
        """,
        params={},
        context=context,
    )
