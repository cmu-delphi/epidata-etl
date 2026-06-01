"""tasks for delphi_nssp"""

from copy import deepcopy
from pathlib import Path

import structlog
from airflow.sdk import task

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_nssp.utils.constants as CONST
from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.pipeline.operators.geomap_operator import run_geomap


def _get_table_columns(table_name: str, table_schema: str) -> list[str]:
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
    source_date_str: str,
    load_table_prefix: str,
    geo_res: str,
    signal: str,
) -> str:
    """Extract data for geographies already present in source (nation, county, hsa_nci)."""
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


def _merge_geo_into_long_table(
    pg_hook: PostgresHookDelphi,
    context: dict,
    signal: str,
    geo_res: str,
    fill_type: str,
    load_table_prefix: str,
    source_date_str: str,
    value_col: str,
) -> None:
    """Merge a geomapped table into the long table."""
    if geo_res == "state" and fill_type == "ave":
        # Duplicate of zero-fill for state; skip
        return
    elif geo_res in CONST.EXTRACT_ONLY_GEOS:
        insert_fill_type = "source"
        short_fill = ""
    elif geo_res == "state":
        insert_fill_type = "source"
        short_fill = "_fz"
    else:
        insert_fill_type = fill_type
        short_fill = f"_f{fill_type[0]}"

    from_table_name = f"{signal}{short_fill}__{geo_res}__{source_date_str}"
    pg_hook.run_template(
        sql=f"""
            INSERT INTO {CONST.PIPELINE_ID}.{load_table_prefix}_{CONST.LONG_TABLE_NAME}_{source_date_str} (
                signal, geo_type, geo_value, fill_method, time_value, {value_col}
            )
            SELECT '{signal}' as signal, '{geo_res}' as geo_type, geo_value, '{insert_fill_type}' as fill_method, time_value, val
            FROM {CONST.PIPELINE_ID}.{from_table_name};
        """,
        params={},
        context=context,
    )


@task
def normalize_nssp_table(source_date_str, load_table_prefix, table_name_normalized, **context):
    """Create a normalized table from the raw one. Note that this WILL always destroy the later table."""
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    from_table_name = f"{load_table_prefix}_{source_date_str}"
    # We need to know which columns are actually present in this raw table.
    present_columns = _get_table_columns(from_table_name, CONST.PIPELINE_ID)
    rename_mapping = deepcopy(CONST.SIGNALS_MAP)
    # Also rename week_end to time_value.
    rename_mapping[CONST.DATE_COLUMN_NAME] = "time_value"
    pg_hook.run_template(
        sql=Path("include/sql/nssp/normalize_nssp_table.sql"),
        params={
            "source": CONST.PIPELINE_ID,
            "from_table_name": from_table_name,
            "to_table_name": table_name_normalized,
            # This column might be buildnumber or BuildNumber depending on
            # source, but SQL is case-insensitive for identifiers (and defaults
            # to lower case).
            "includes_buildnumber": "buildnumber" in present_columns,
            "raw_value_columns": [col_name for col_name in CONST.RAW_VALUE_COLUMNS if col_name in present_columns],
            # the non-string columns need to be converted from strings during normalization
            "convert_columns": [
                (col_name, col_type)
                for col_name, col_type in CONST.ALL_COLUMNS.items()
                if (col_name in present_columns and col_type != "text")
            ],
            # string columns remain the same
            "text_columns": [
                col_name
                for col_name, col_type in CONST.ALL_COLUMNS.items()
                if (col_name in present_columns and col_type == "text")
            ],
            "rename_column_mapping": [
                (old_col_name, new_col_name)
                for old_col_name, new_col_name in rename_mapping.items()
                if old_col_name in present_columns
            ],
        },
        context=context,
    )


@task(pool="postgres_pool")
def nssp_geomapping(
    source_date_str: str,
    load_table_prefix: str,
    crosswalk_table_name: str,
    value_col: str,
    **context,
):
    """Perform all geomapping operations in a single task."""
    logger = structlog.get_logger("airflow.task")

    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)

    # Get the columns present, which could be fewer than we expect, but
    # gracefully handle fewer.
    from_table_name = f"{load_table_prefix}_{source_date_str}"
    present_columns = _get_table_columns(from_table_name, CONST.PIPELINE_ID)
    signal_columns = [CONST.SIGNALS_MAP[old_col] for old_col in present_columns if old_col in CONST.SIGNALS_MAP.keys()]
    logger.debug(f"Present signal columns for geomapping: {signal_columns}")

    # Phase 1: Extract present geos (nation, county, hsa_nci)
    for signal in signal_columns:
        for geo_res in CONST.EXTRACT_ONLY_GEOS:
            _extract_present_geo(pg_hook, context, source_date_str, load_table_prefix, geo_res, signal)
            _merge_geo_into_long_table(
                pg_hook, context, signal, geo_res, "", load_table_prefix, source_date_str, value_col
            )
            logger.debug(
                f"Completed extracting already present geos for signal: {signal}, geo_res: {geo_res}, fill_type: ''"
            )

    # Phase 2: Geomap non-present geos (state, hhs, hrr, msa)
    mapped_geos = list(set(CONST.GEOS) - set(CONST.EXTRACT_ONLY_GEOS))
    fill_types = ["zero", "ave"]
    normalized_table_name = f"{load_table_prefix}_normalized_{source_date_str}"

    for signal in signal_columns:
        for geo_res in mapped_geos:
            for fill_type in fill_types:
                # Determine source geo params
                if geo_res in ["state", "hhs", "census_region", "census_division"]:
                    from_code = "state_name"
                    filter_conditions = "data_table.county = 'All' AND data_table.geography != 'United States'"
                    from_geo_col = "geography"
                else:
                    from_code = "county"
                    filter_conditions = "data_table.county != 'All' AND data_table.geography != 'United States'"
                    from_geo_col = "fips"

                to_table_name = f"{signal}_f{fill_type[0]}__{geo_res}__{source_date_str}"

                run_geomap(
                    pg_hook=pg_hook,
                    context=context,
                    source=CONST.PIPELINE_ID,
                    rate_like=True,
                    missing_fill_ave=(fill_type == "ave"),
                    from_table_name=normalized_table_name,
                    to_table_name=to_table_name,
                    from_code=from_code,
                    to_code=geo_res,
                    data_col=signal,
                    group_by_cols=["time_value"],
                    crosswalk_table_name=crosswalk_table_name,
                    filter_conditions=filter_conditions,
                    from_geo_col=from_geo_col,
                )

                _merge_geo_into_long_table(
                    pg_hook, context, signal, geo_res, fill_type, load_table_prefix, source_date_str, value_col
                )
                logger.debug(f"Completed geomapping for signal: {signal}, geo_res: {geo_res}, fill_type: {fill_type}")


@task
def make_acq_table(load_table_prefix, source_date_str, value_col, **context):
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    from_table = f"{CONST.PIPELINE_ID}.{load_table_prefix}_{CONST.LONG_TABLE_NAME}_{source_date_str}"
    acquisition_table = f"{CONST.PIPELINE_ID}.{load_table_prefix}_acq_table_{source_date_str}"
    pg_hook.run_template(
        sql=f"""
            DROP TABLE IF EXISTS {acquisition_table};
            CREATE TABLE {acquisition_table} AS
            SELECT time_value, geo_type, geo_value,
                signal || CASE
                              WHEN fill_method = 'source' THEN ''
                              WHEN fill_method = 'ave'    THEN '_fa'
                              WHEN fill_method = 'zero'   THEN '_fz'
                          END AS signal,
                {value_col} AS value
            FROM {from_table};
            CREATE INDEX ON {acquisition_table} (geo_type, signal, time_value);
        """,
        params={},
        context=context,
    )

    return acquisition_table
