"""tasks for delphi_nssp"""

from pathlib import Path

import structlog
from airflow.sdk import task

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_nssp.utils.constants as CONST
from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.pipeline.operators.geomap_operator import run_geomap
from dags.common.pipeline.utils.helper_functions import log_rows

logger = structlog.get_logger("nssp_tasks")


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


# Geos already present in the source data, just needing extraction (no crosswalk
# aggregation). Each entry is (geo_res, filter, geo_value_expr).
_EXTRACT_GEO_CONFIGS = [
    ("nation", "data_table.geography = 'United States'", "'us'"),
    ("county", "data_table.county != 'All' AND data_table.geography != 'United States'", "data_table.fips"),
    ("hsa_nci", "data_table.hsa_nci_id IS NOT NULL AND data_table.hsa_nci_id != 'All'", "data_table.hsa_nci_id"),
]


def _build_present_geos_sql(
    file_ts: str,
    load_table_prefix: str,
    value_col: str,
) -> str:
    """Build the INSERT that extracts all present geos into the long table.

    Reads from the long-format normalized table, so no per-signal loop is
    needed — GROUP BY signal handles every signal in one statement.
    """
    normalized_long = f"{CONST.PIPELINE_ID}.{load_table_prefix}_normalized_{file_ts}"
    long_table = f"{CONST.PIPELINE_ID}.{load_table_prefix}_{CONST.LONG_TABLE_NAME}_{file_ts}"

    union_parts = []
    for geo_res, filter_cond, geo_value_col in _EXTRACT_GEO_CONFIGS:
        union_parts.append(
            f"SELECT signal, '{geo_res}' as geo_type, "
            f"{geo_value_col} as geo_value, 'source' as fill_method, "
            f"time_value, MIN(value) as {value_col} "
            f"FROM {normalized_long} data_table "
            f"WHERE {filter_cond} "
            f"GROUP BY signal, time_value, geo_value"
        )

    return (
        f"INSERT INTO {long_table} (signal, geo_type, geo_value, fill_method, time_value, {value_col})\n"
        f"{'\n UNION ALL '.join(union_parts)};"
    )


def _build_merge_sql(
    geomapped_table: str,
    geo_res: str,
    fill_method: str,
    load_table_prefix: str,
    file_ts: str,
    value_col: str,
) -> str:
    """Build the INSERT that merges a geomapped intermediate table into the long table.

    The intermediate table already carries the ``signal`` column (it was a
    group_by col in the transform), so this is a straight copy with the geo
    metadata stamped on.
    """
    long_table = f"{CONST.PIPELINE_ID}.{load_table_prefix}_{CONST.LONG_TABLE_NAME}_{file_ts}"
    # Truncate after merging so leftover rows can never be double-inserted by
    # a later iteration reusing the staging table.
    return (
        f"INSERT INTO {long_table} (signal, geo_type, geo_value, fill_method, time_value, {value_col})\n"
        f"SELECT signal, '{geo_res}' as geo_type, geo_value, '{fill_method}' as fill_method, time_value, {value_col}\n"
        f"FROM {CONST.PIPELINE_ID}.{geomapped_table};\n"
        f"TRUNCATE TABLE {CONST.PIPELINE_ID}.{geomapped_table};"
    )


@task
def normalize_nssp_table(file_ts, load_table_prefix, table_name_normalized, **context):
    """Create a normalized table from the raw one. Note that this WILL always destroy the later table."""
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    from_table_name = f"{load_table_prefix}_{file_ts}"
    # We need to know which columns are actually present in this raw table.
    present_columns = _get_table_columns(from_table_name, CONST.PIPELINE_ID)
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
            # The date column name before rename — aliased to time_value in the pivot.
            "date_column": CONST.DATE_COLUMN_NAME,
            # (old_name, new_name) pairs for signal columns — used in the CROSS JOIN LATERAL VALUES.
            "signal_rename_pairs": [
                (old_col, CONST.SIGNALS_MAP[old_col]) for old_col in present_columns if old_col in CONST.SIGNALS_MAP
            ],
        },
        context=context,
    )
    log_rows(pg_hook, CONST.PIPELINE_ID, from_table_name, step="raw_loaded")
    log_rows(pg_hook, CONST.PIPELINE_ID, table_name_normalized, step="normalized")


@task(pool="postgres_pool")
def nssp_geomapping(
    file_ts: str,
    load_table_prefix: str,
    crosswalk_table_name: str,
    value_col: str,
    **context,
):
    """Perform all geomapping operations in a single transaction.

    Reads from the long-format normalized table (signal, value columns) created
    by normalize_nssp_table. Because the table is long, ``signal`` is just
    another group_by col: each (geo_res, fill_method) runs ONE common transform
    that handles every signal via GROUP BY signal — replacing the old per-signal
    Python loop. NSSP signals are all rate-like.

    Every statement (present-geo extraction, the per-(geo, fill) transforms, and
    their merges) is collected and run in one ``pg_hook.run()`` call, i.e. one
    transaction with a single commit. This both avoids per-statement transaction
    overhead and makes the whole geomapping step atomic: a failure rolls the
    long table back to empty rather than leaving it half-populated.
    """
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)

    statements = []

    # Phase 1: Extract present geos (nation, county, hsa_nci) — single INSERT.
    statements.append(_build_present_geos_sql(file_ts, load_table_prefix, value_col))

    # Phase 2: Geomap non-present geos (state, hhs, census_region, census_division, hrr, msa).
    mapped_geos = list(set(CONST.GEOS) - set(CONST.EXTRACT_ONLY_GEOS))
    normalized_table_name = f"{load_table_prefix}_normalized_{file_ts}"
    # One staging table reused by every (geo, fill) iteration: each transform
    # drop-creates it and the merge right after reads it, still sequential
    # inside the single transaction. It must carry load_table_prefix: github
    # and socrata files can share file_ts, so unprefixed names would let
    # concurrent runs clobber each other.
    staging_table_name = f"{load_table_prefix}_geomap_staging_{file_ts}"
    fill_types = ["zero", "ave"]

    for geo_res in mapped_geos:
        if geo_res in ["state", "hhs", "census_region", "census_division"]:
            from_code = "state_name"
            filter_conditions = "data_table.county = 'All' AND data_table.geography != 'United States'"
            from_geo_col = "geography"
        else:
            from_code = "county"
            filter_conditions = "data_table.county != 'All' AND data_table.geography != 'United States'"
            from_geo_col = "fips"

        for fill_type in fill_types:
            # State ave-fill is identical to state zero-fill (a single source geo
            # maps to itself), so skip it to avoid duplicate rows.
            if geo_res == "state" and fill_type == "ave":
                continue

            # Render (don't execute) the transform; it CREATEs the staging
            # table that the merge below reads, both in the same transaction.
            statements.append(
                run_geomap(
                    pg_hook=pg_hook,
                    context=context,
                    source=CONST.PIPELINE_ID,
                    rate_like=True,
                    missing_fill_ave=(fill_type == "ave"),
                    from_table_name=normalized_table_name,
                    to_table_name=staging_table_name,
                    from_code=from_code,
                    to_code=geo_res,
                    # Long table: one value column, signal carried as a group_by col.
                    data_col=value_col,
                    group_by_cols=["time_value", "signal"],
                    crosswalk_table_name=crosswalk_table_name,
                    filter_conditions=filter_conditions,
                    from_geo_col=from_geo_col,
                    return_sql=True,
                )
            )

            # State is already at state granularity, so its zero-fill is really a
            # passthrough — record it as 'source' to match the old flow.
            fill_method = "source" if geo_res == "state" else fill_type
            statements.append(
                _build_merge_sql(
                    staging_table_name,
                    geo_res,
                    fill_method,
                    load_table_prefix,
                    file_ts,
                    value_col,
                )
            )

    # One transaction, one commit: atomic and free of per-statement overhead.
    pg_hook.run("\n".join(statements))

    # The staging table is truncated inside the transaction above, so per-stage
    # counts can't be read from it afterwards. The long table's (geo_type,
    # fill_method) breakdown recovers the same information: one row group per
    # merge statement.
    long_table = f"{load_table_prefix}_{CONST.LONG_TABLE_NAME}_{file_ts}"
    for geo_type, fill_method, rows in pg_hook.get_records(
        f"SELECT geo_type, fill_method, count(*) FROM {CONST.PIPELINE_ID}.{long_table} "
        f"GROUP BY geo_type, fill_method ORDER BY geo_type, fill_method"
    ):
        logger.info("stage rowcount", step="geomapped", geo_type=geo_type, fill_method=fill_method, rows=rows)
    log_rows(pg_hook, CONST.PIPELINE_ID, long_table, step="long_total")


@task
def make_acq_table(load_table_prefix, file_ts, value_col, **context):
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    from_table = f"{CONST.PIPELINE_ID}.{load_table_prefix}_{CONST.LONG_TABLE_NAME}_{file_ts}"
    acquisition_table = f"{CONST.PIPELINE_ID}.{load_table_prefix}_acq_table_{file_ts}"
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
    log_rows(pg_hook, CONST.PIPELINE_ID, f"{load_table_prefix}_acq_table_{file_ts}", step="acq_table")

    return acquisition_table
