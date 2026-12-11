"""tasks for delphi_nndss"""

from pathlib import Path

import structlog
from airflow.sdk import task

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_nndss.utils.constants as CONST
from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.pipeline.operators.geomap_operator import run_geomap
from dags.common.pipeline.utils.derived import sql_bool
from dags.common.pipeline.utils.helper_functions import get_table_columns, log_rows


def _extract_present_geo(
    pg_hook: PostgresHookDelphi,
    context: dict,
    normalized_table_name: str,
    table_name: str,
    geo_res: str,
    disease_signal: tuple[str, str],
) -> str:  # pragma: no cover
    """Extract data for geographies already present in source (nation)."""
    if geo_res == "nation":
        # NNDSS reports "TOTAL" for national level
        filter_conditions = "data_table.reporting_area = 'TOTAL'"
        geo_value_col = "'us'"
    else:
        raise ValueError(f"Unexpected geo_res for extraction: {geo_res}")

    pg_hook.run_template(
        sql=f"""
            DROP TABLE IF EXISTS {CONST.PIPELINE_ID}.{table_name};
            CREATE TABLE {CONST.PIPELINE_ID}.{table_name} AS
            SELECT time_value, {geo_value_col} as geo_value, cases as value
            FROM {CONST.PIPELINE_ID}.{normalized_table_name} data_table
            WHERE {filter_conditions}
                AND signal = '{disease_signal[0]}'
            GROUP BY time_value, geo_value, cases
            ORDER BY geo_value, time_value DESC;
        """,
        params={},
        context=context,
    )
    return table_name


def _merge_geo_into_long_table(
    pg_hook: PostgresHookDelphi,
    context: dict,
    from_table_name: str,
    disease_signal: tuple[str, str],
    geo_res: str,
    long_table_name: str,
) -> None:
    """Merge a geomapped table into the long table."""
    fill_method = "source" if geo_res in CONST.EXTRACT_ONLY_GEOS + CONST.SOURCE_GEOS else "ave"

    api_signal = f"{disease_signal[1]}_cases"
    # Puerto Rico has no Census region or division. The crosswalk maps it to the
    # sentinel '0', which is not a geo to publish.
    pg_hook.run_template(
        sql=f"""
            INSERT INTO {CONST.PIPELINE_ID}.{long_table_name} (
                signal, geo_type, geo_value, fill_method, delphi_derived, time_value, value
            )
            SELECT '{api_signal}' as signal, '{geo_res}' as geo_type, geo_value, '{fill_method}' as fill_method, {sql_bool(fill_method != 'source')} as delphi_derived, time_value, value
            FROM {CONST.PIPELINE_ID}.{from_table_name}
            WHERE geo_value <> '0';
            TRUNCATE TABLE {CONST.PIPELINE_ID}.{from_table_name};
        """,
        params={},
        context=context,
    )


@task
def normalize_nndss_table(from_table_name, to_table_name, crosswalk_table_name, **context):  # pragma: no cover
    """Create a normalized table from the raw one. See normalize_nndss_table.sql."""
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)

    present_columns = get_table_columns(pg_hook, from_table_name, CONST.PIPELINE_ID)

    pg_hook.run_template(
        sql=Path("include/sql/nndss/normalize_nndss_table.sql"),
        params={
            "source": CONST.PIPELINE_ID,
            "from_table_name": from_table_name,
            "to_table_name": to_table_name,
            "excluded_locations": tuple(CONST.EXCLUDED_LOCATIONS),
            "crosswalk_table_name": crosswalk_table_name,
            "has_flag": "m1_flag" in present_columns,
        },
        context=context,
    )
    # pull_nndss_from_s3 is a shared S3ToPostgresOperator we don't modify, so
    # log the raw table's count here, at the start of the next pg_hook task.
    log_rows(pg_hook, CONST.PIPELINE_ID, from_table_name, step="raw_loaded")
    log_rows(pg_hook, CONST.PIPELINE_ID, to_table_name, step="normalized")


@task(pool="postgres_pool")
def nndss_geomapping(
    normalized_table_name: str,
    long_table_name: str,
    table_prefix: str,
    file_ts: str,
    crosswalk_table_name: str,
    **context,
):
    """Perform all geomapping operations in a single task."""
    logger = structlog.get_logger("airflow.task")
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)

    # One staging table for the whole signal/geo loop, so its name stays under
    # Postgres' 63-char limit (disease names are unbounded) and matches
    # cleanup's {table_prefix}%{file_ts} pattern.
    staging_table_name = f"{table_prefix}_geomap_staging_{file_ts}"

    signals_query = pg_hook.get_records(f"""
        SELECT DISTINCT signal
        FROM {CONST.PIPELINE_ID}.{normalized_table_name}
        WHERE signal IS NOT NULL
    """)
    disease_signals_name_map = [
        (
            str(signal[0]).replace("'", "''"),
            str(signal[0])
            .lower()
            .replace(" ", "_")
            .replace(",", "_")
            .replace("-", "_")
            .replace("(", "_")
            .replace(")", "_")
            .replace(".", "_")
            .replace("/", "_")
            .replace("<", "lt")
            .replace("'", "")
            .replace("&", "and"),
        )
        for signal in signals_query
    ]
    logger.debug(f"Processing disease signals: {disease_signals_name_map}")

    # Phase 1: Extract present geos (nation)
    # TODO: Not implemented (currently EXTRACT_ONLY_GEOS is empty).
    for disease_signal in disease_signals_name_map:
        for geo_res in CONST.EXTRACT_ONLY_GEOS:
            _extract_present_geo(pg_hook, context, normalized_table_name, staging_table_name, geo_res, disease_signal)
            _merge_geo_into_long_table(pg_hook, context, staging_table_name, disease_signal, geo_res, long_table_name)
            logger.debug(f"Completed extracting geos for disease: {disease_signal[1]}, geo_res: {geo_res}")

    # Phase 2: Geomap the remaining geos (CONST.GEOS minus EXTRACT_ONLY_GEOS).
    # Missing states are filled with the population-weighted average of the
    # present ones. SOURCE_GEOS map one-to-one, so they get no fill.
    mapped_geos = list(set(CONST.GEOS) - set(CONST.EXTRACT_ONLY_GEOS))

    for disease_signal in disease_signals_name_map:
        for geo_res in mapped_geos:
            run_geomap(
                pg_hook=pg_hook,
                context=context,
                source=CONST.PIPELINE_ID,
                rate_like=False,  # NNDSS reports counts, not rates
                missing_fill_ave=True,
                from_table_name=normalized_table_name,
                to_table_name=staging_table_name,
                from_code="state_name",
                to_code=geo_res,
                data_col="cases",
                group_by_cols=["time_value"],
                crosswalk_table_name=crosswalk_table_name,
                filter_conditions=f"data_table.signal = '{disease_signal[0]}'",
                from_geo_col="reporting_area",
            )
            _merge_geo_into_long_table(pg_hook, context, staging_table_name, disease_signal, geo_res, long_table_name)
            logger.debug(f"Completed geomapping for disease: {disease_signal[1]}, geo_res: {geo_res}")

    # staging_table_name is truncated by every merge call, so per-(disease,geo)
    # counts can't be read from it afterwards. The long table's (geo_type,
    # signal) breakdown recovers the same information: one row group per merge.
    for geo_type, signal, rows in pg_hook.get_records(
        f"SELECT geo_type, signal, count(*) FROM {CONST.PIPELINE_ID}.{long_table_name} "
        f"GROUP BY geo_type, signal ORDER BY geo_type, signal"
    ):
        logger.info("stage rowcount", step="geomapped", geo_type=geo_type, signal=signal, rows=rows)
    log_rows(pg_hook, CONST.PIPELINE_ID, long_table_name, step="long_total")
