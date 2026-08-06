"""tasks for delphi_nndss"""

from pathlib import Path

import structlog
from airflow.sdk import task

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_nndss.utils.constants as CONST
from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.pipeline.operators.geomap_operator import run_geomap
from dags.common.pipeline.utils.helper_functions import log_rows


def _get_table_columns(table_name: str, table_schema: str) -> list[str]:  # pragma: no cover
    """Get the list of column names for a given table.

    Useful when raw files have inconsistent columns.
    """
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    column_tuples = pg_hook.get_records(f"""
    SELECT column_name FROM information_schema.columns
    WHERE table_name = '{table_name}' AND
          table_schema = '{table_schema}'
    """)
    return [column[0] for column in column_tuples]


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
    fill_type: str,
    long_table_name: str,
) -> None:  # pragma: no cover
    """Merge a geomapped table into the long table."""
    if geo_res in CONST.EXTRACT_ONLY_GEOS or geo_res == "state":
        insert_fill_type = "source"
    else:
        insert_fill_type = fill_type

    api_signal = f"{disease_signal[1]}_cases"
    pg_hook.run_template(
        sql=f"""
            INSERT INTO {CONST.PIPELINE_ID}.{long_table_name} (
                signal, geo_type, geo_value, fill_method, time_value, value
            )
            SELECT '{api_signal}' as signal, '{geo_res}' as geo_type, geo_value, '{insert_fill_type}' as fill_method, time_value, value
            FROM {CONST.PIPELINE_ID}.{from_table_name};
            TRUNCATE TABLE {CONST.PIPELINE_ID}.{from_table_name};
        """,
        params={},
        context=context,
    )


@task
def normalize_nndss_table(from_table_name, to_table_name, **context):  # pragma: no cover
    """Create a normalized table from the raw one.

    This converts MMWR year+week to YYYYWW format and structures data for geomapping.
    """
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)

    # Get columns present in the table
    present_columns = _get_table_columns(from_table_name, CONST.PIPELINE_ID)

    # Filter to only columns that are present
    value_columns = [old_name for old_name, _, _ in CONST.COLUMNS if old_name.startswith("m")]
    rename_and_type_mapping = [
        (old_name, col_type, new_name) for old_name, col_type, new_name in CONST.COLUMNS if old_name in present_columns
    ]

    pg_hook.run_template(
        sql=Path("include/sql/nndss/normalize_nndss_table.sql"),
        params={
            "source": CONST.PIPELINE_ID,
            "from_table_name": from_table_name,
            "to_table_name": to_table_name,
            "value_columns": [col for col in value_columns if col in present_columns],
            "rename_column_mapping": rename_and_type_mapping,
            "excluded_locations": tuple(CONST.EXCLUDED_LOCATIONS),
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
):  # pragma: no cover
    """Perform all geomapping operations in a single task."""
    logger = structlog.get_logger("airflow.task")
    pg_hook = PostgresHookDelphi(postgres_conn_id=CONST.PG_CONN_ID)

    # One staging table reused across the signal/geo loop (each iteration
    # drop-creates it, then merges it into the long table). Per-signal names
    # like {disease_signal}__{geo}__{file_ts} embed data-derived disease names
    # of unbounded length, silently truncating at Postgres' 63-char identifier
    # limit (colliding across runs and never matching cleanup). It carries
    # table_prefix so runs of different prefixes sharing a file_ts can't
    # clobber each other.
    staging_table_name = f"{table_prefix}_geomap_staging_{file_ts}"

    # Get all unique disease signals from the data
    signals_query = pg_hook.get_records(f"""
        SELECT DISTINCT signal
        FROM {CONST.PIPELINE_ID}.{normalized_table_name}
        WHERE signal IS NOT NULL
    """)
    # TODO: Maybe be explicit?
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
            _merge_geo_into_long_table(
                pg_hook, context, staging_table_name, disease_signal, geo_res, "", long_table_name
            )
            logger.debug(f"Completed extracting geos for disease: {disease_signal[1]}, geo_res: {geo_res}")

    # Phase 2: Geomap non-present geos (state, hhs)
    mapped_geos = list(set(CONST.GEOS) - set(CONST.EXTRACT_ONLY_GEOS))
    fill_types = ["zero"]  # NNDSS typically uses zero-fill

    for disease_signal in disease_signals_name_map:
        for geo_res in mapped_geos:
            for fill_type in fill_types:
                # NNDSS uses state names for mapping
                from_code = "state_name"
                filter_conditions = (
                    f"data_table.reporting_area != 'TOTAL' AND data_table.signal = '{disease_signal[0]}'"
                )
                from_geo_col = "reporting_area"

                run_geomap(
                    pg_hook=pg_hook,
                    context=context,
                    source=CONST.PIPELINE_ID,
                    rate_like=False,  # NNDSS reports counts, not rates
                    missing_fill_ave=(fill_type == "ave"),
                    from_table_name=normalized_table_name,
                    to_table_name=staging_table_name,
                    from_code=from_code,
                    to_code=geo_res,
                    data_col="cases",
                    group_by_cols=["time_value"],
                    crosswalk_table_name=crosswalk_table_name,
                    filter_conditions=filter_conditions,
                    from_geo_col=from_geo_col,
                )

                _merge_geo_into_long_table(
                    pg_hook, context, staging_table_name, disease_signal, geo_res, fill_type, long_table_name
                )
                logger.debug(
                    f"Completed geomapping for disease: {disease_signal[1]}, geo_res: {geo_res}, fill_type: {fill_type}"
                )

    # staging_table_name is truncated by every merge call, so per-(disease,geo)
    # counts can't be read from it afterwards. The long table's (geo_type,
    # signal) breakdown recovers the same information: one row group per merge.
    for geo_type, signal, rows in pg_hook.get_records(
        f"SELECT geo_type, signal, count(*) FROM {CONST.PIPELINE_ID}.{long_table_name} "
        f"GROUP BY geo_type, signal ORDER BY geo_type, signal"
    ):
        logger.info("stage rowcount", step="geomapped", geo_type=geo_type, signal=signal, rows=rows)
    log_rows(pg_hook, CONST.PIPELINE_ID, long_table_name, step="long_total")


@task
def make_acq_table(from_table_name: str, acquisition_table_name: str, **context):  # pragma: no cover
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    pg_hook.run_template(
        sql=f"""
            DROP TABLE IF EXISTS {acquisition_table_name};
            CREATE TABLE {acquisition_table_name} AS
            SELECT time_value, geo_type, geo_value,
                signal || CASE
                              WHEN fill_method = 'source' THEN ''
                              WHEN fill_method = 'ave'    THEN '_fa'
                              WHEN fill_method = 'zero'   THEN '_fz'
                          END AS signal,
                value
            FROM {from_table_name};
            CREATE INDEX ON {acquisition_table_name} (geo_type, signal, time_value);
        """,
        params={},
        context=context,
    )

    return acquisition_table_name
