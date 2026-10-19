"""Geomapping tasks for delphi_nwss_wval."""

from pathlib import Path

import structlog
from airflow.sdk import task
from airflow.sdk.exceptions import AirflowFailException

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_nwss_wval.utils.constants as CONST
from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.pipeline.operators.geomap_operator import run_geomap
from dags.common.pipeline.utils.helper_functions import log_rows

logger = structlog.get_logger("nwss_wval_tasks")

SQL_DIR = Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/nwss_wval")


def _geomap_sql(
    pg_hook, context, from_table_name, to_table_name, from_code, to_code, crosswalk_table_name, filter_conditions
):
    """Render a rate-like, average-filled geomap of the long table's value column."""
    return run_geomap(
        pg_hook=pg_hook,
        context=context,
        source=CONST.PIPELINE_ID,
        rate_like=True,
        missing_fill_ave=True,
        from_table_name=from_table_name,
        to_table_name=to_table_name,
        from_code=from_code,
        to_code=to_code,
        data_col="value",
        group_by_cols=["time_value", "signal"],
        crosswalk_table_name=crosswalk_table_name,
        filter_conditions=filter_conditions,
        return_sql=True,
    )


def _merge_sql(pg_hook, context, long_table_name, staging_table_name, geo_type):
    return pg_hook.render_sql(
        SQL_DIR / "merge_geomapped.sql",
        {
            "pipeline_id": CONST.PIPELINE_ID,
            "long_table_name": long_table_name,
            "staging_table_name": staging_table_name,
            "geo_type": geo_type,
            "fill_method": "ave",
        },
        context,
    )


@task(pool="postgres_pool")
def nwss_wval_geomapping(
    long_table_name: str,
    sewershed_crosswalk_name: str,
    piece_table_name: str,
    staging_table_name: str,
    crosswalk_table_name: str,
    **context,
):
    """Aggregate sewershed values to msa, hsa_nci, state, and the geos above state.

    The order is:
      1. sewershed -> SEWERSHED_ROLLUP_GEOS, weighted by population_served.
      2. sewershed -> msa_state piece, weighted by population_served.
      3. msa_state -> state, weighted by the census population of the piece.
      4. state -> STATE_ROLLUP_GEOS, weighted by the census population of the state.
    All steps are average-filled, so a missing geo gets the average of the present geos.
    One transaction runs all steps, so a failure leaves no partial geomapped rows.
    """
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    sewershed_crosswalk = f"{CONST.PIPELINE_ID}.{sewershed_crosswalk_name}"
    sewershed_filter = f"data_table.geo_type = '{CONST.GEO_TYPE}'"

    statements = [
        pg_hook.render_sql(
            SQL_DIR / "build_sewershed_pairs.sql",
            {
                "pipeline_id": CONST.PIPELINE_ID,
                "pairs_table_name": f"{sewershed_crosswalk_name}_pairs",
                "sewershed_population_table": GLOBAL_CONST.SEWERSHED_POPULATION_TABLE,
                "crosswalk_table_name": crosswalk_table_name,
                "sewershed_crosswalk_table": CONST.NWSS_SEWERSHED_CROSSWALK,
                "msa_state_geo": CONST.MSA_STATE_GEO,
                "territory_piece_prefix": CONST.TERRITORY_PIECE_PREFIX,
            },
            context,
        ),
    ]
    for geo_type in CONST.SEWERSHED_ROLLUP_GEOS:
        statements.append(
            _geomap_sql(
                pg_hook,
                context,
                long_table_name,
                staging_table_name,
                CONST.GEO_TYPE,
                geo_type,
                sewershed_crosswalk,
                sewershed_filter,
            )
        )
        statements.append(_merge_sql(pg_hook, context, long_table_name, staging_table_name, geo_type))
    statements += [
        _geomap_sql(
            pg_hook,
            context,
            long_table_name,
            piece_table_name,
            CONST.GEO_TYPE,
            CONST.MSA_STATE_GEO,
            sewershed_crosswalk,
            sewershed_filter,
        ),
        _geomap_sql(
            pg_hook,
            context,
            piece_table_name,
            staging_table_name,
            CONST.MSA_STATE_GEO,
            "state",
            sewershed_crosswalk,
            "TRUE",
        ),
        _merge_sql(pg_hook, context, long_table_name, staging_table_name, "state"),
    ]
    for geo_type in CONST.STATE_ROLLUP_GEOS:
        statements.append(
            _geomap_sql(
                pg_hook,
                context,
                long_table_name,
                staging_table_name,
                "state",
                geo_type,
                crosswalk_table_name,
                "data_table.geo_type = 'state'",
            )
        )
        statements.append(_merge_sql(pg_hook, context, long_table_name, staging_table_name, geo_type))

    pg_hook.run("\n".join(statements))

    for geo_type, rows in pg_hook.get_records(
        f"SELECT geo_type, count(*) FROM {CONST.PIPELINE_ID}.{long_table_name} GROUP BY geo_type ORDER BY geo_type"
    ):
        logger.info("stage rowcount", step="geomapped", geo_type=geo_type, rows=rows)
    log_rows(pg_hook, CONST.PIPELINE_ID, long_table_name, step="long_total")


@task
def validate_sewershed_coverage(long_table_name: str, sewershed_crosswalk_name: str, **context):
    """Fail if a sewershed in the feed has no msa_state piece, because then no geo above sewershed has it.

    Usual causes: the site is not yet in the delphi_nwss sewershed crosswalk, all of
    its county FIPS are junk, or it has no positive population_served.
    """
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    unmapped = [
        row[0]
        for row in pg_hook.get_records(
            pg_hook.render_sql(
                SQL_DIR / "unmapped_sewersheds.sql",
                {
                    "pipeline_id": CONST.PIPELINE_ID,
                    "long_table_name": long_table_name,
                    "pairs_table_name": f"{sewershed_crosswalk_name}_pairs",
                    "msa_state_geo": CONST.MSA_STATE_GEO,
                },
                context,
            )
        )
    ]
    if unmapped:
        raise AirflowFailException(
            f"{len(unmapped)} sewersheds have no msa_state mapping and are absent from every aggregate geo: {unmapped}"
        )
