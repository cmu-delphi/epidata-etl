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
    pg_hook,
    context,
    from_table_name,
    to_table_name,
    from_code,
    to_code,
    crosswalk_table_name,
    filter_conditions,
    crosswalk_keys=None,
):
    """Render a rate-like, average-filled geomap of the value column."""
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
        crosswalk_keys=crosswalk_keys,
        return_sql=True,
    )


def _merge_sql(pg_hook, context, long_table_name, staging_table_name, geo_type, signal_suffix):
    return pg_hook.render_sql(
        SQL_DIR / "merge_geomapped.sql",
        {
            "pipeline_id": CONST.PIPELINE_ID,
            "long_table_name": long_table_name,
            "staging_table_name": staging_table_name,
            "geo_type": geo_type,
            "fill_method": "ave",
            "signal_suffix": signal_suffix,
        },
        context,
    )


@task(pool="postgres_pool")
def nwss_wval_geomapping(
    long_table_name: str,
    aux_table_name: str,
    sewershed_crosswalk_name: str,
    caps_table_name: str,
    clipped_table_name: str,
    piece_table_name: str,
    staging_table_name: str,
    crosswalk_table_name: str,
    **context,
):
    """Aggregate sewershed values to msa, hsa_nci, state, and the geos above state.

    <disease>_wval_msa_pop_weighted, all average-filled, from the clipped sewershed values:
      0. clip each sewershed value at the cap of its baseline period (clip_sewershed_values.sql).
      1. sewershed -> SEWERSHED_ROLLUP_GEOS, weighted by the population_served of each WVAL row.
      2. sewershed -> msa_state piece, weighted the same way.
      3. msa_state -> state, weighted by the census population of the piece.
      4. state -> STATE_ROLLUP_GEOS, weighted by the census population of the state.
    <disease>_wval_median:
      5. state: median of the unclipped sites in the state. nation: median of the state medians.
    One transaction runs all steps, so a failure leaves no partial geomapped rows.
    """
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    pairs_table_name = f"{sewershed_crosswalk_name}_pairs"
    sewershed_crosswalk = f"{CONST.PIPELINE_ID}.{sewershed_crosswalk_name}"
    sewershed_filter = f"data_table.geo_type = '{CONST.GEO_TYPE}'"
    pop_weighted_state_filter = (
        f"data_table.geo_type = 'state' AND data_table.signal LIKE '%{CONST.POP_WEIGHTED_SUFFIX}'"
    )

    statements = [
        pg_hook.render_sql(
            SQL_DIR / "build_sewershed_pairs.sql",
            {
                "pipeline_id": CONST.PIPELINE_ID,
                "pairs_table_name": pairs_table_name,
                "aux_table_name": aux_table_name,
                "crosswalk_table_name": crosswalk_table_name,
                "sewershed_crosswalk_table": CONST.NWSS_SEWERSHED_CROSSWALK,
                "msa_state_geo": CONST.MSA_STATE_GEO,
                "state_only_piece_prefix": CONST.STATE_ONLY_PIECE_PREFIX,
            },
            context,
        ),
        pg_hook.render_sql(
            SQL_DIR / "clip_sewershed_values.sql",
            {
                "pipeline_id": CONST.PIPELINE_ID,
                "long_table_name": long_table_name,
                "caps_table_name": caps_table_name,
                "clipped_table_name": clipped_table_name,
                "geo_type": CONST.GEO_TYPE,
                "cap_quantile": CONST.CAP_QUANTILE,
                "baseline_resets": [
                    (f"{disease}_wval", month, day)
                    for disease, resets in CONST.BASELINE_RESETS.items()
                    for month, day in resets
                ],
            },
            context,
        ),
    ]
    for geo_type in CONST.SEWERSHED_ROLLUP_GEOS:
        statements += [
            _geomap_sql(
                pg_hook,
                context,
                clipped_table_name,
                staging_table_name,
                CONST.GEO_TYPE,
                geo_type,
                sewershed_crosswalk,
                sewershed_filter,
                CONST.TIME_VARYING_CROSSWALK_KEYS,
            ),
            _merge_sql(pg_hook, context, long_table_name, staging_table_name, geo_type, CONST.POP_WEIGHTED_SUFFIX),
        ]
    statements += [
        _geomap_sql(
            pg_hook,
            context,
            clipped_table_name,
            piece_table_name,
            CONST.GEO_TYPE,
            CONST.MSA_STATE_GEO,
            sewershed_crosswalk,
            sewershed_filter,
            CONST.TIME_VARYING_CROSSWALK_KEYS,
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
        _merge_sql(pg_hook, context, long_table_name, staging_table_name, "state", CONST.POP_WEIGHTED_SUFFIX),
    ]
    # The state rows already carry the suffix.
    for geo_type in CONST.STATE_ROLLUP_GEOS:
        statements += [
            _geomap_sql(
                pg_hook,
                context,
                long_table_name,
                staging_table_name,
                "state",
                geo_type,
                crosswalk_table_name,
                pop_weighted_state_filter,
            ),
            _merge_sql(pg_hook, context, long_table_name, staging_table_name, geo_type, ""),
        ]
    statements.append(
        pg_hook.render_sql(
            SQL_DIR / "median_by_state.sql",
            {
                "pipeline_id": CONST.PIPELINE_ID,
                "long_table_name": long_table_name,
                "pairs_table_name": pairs_table_name,
                "geo_type": CONST.GEO_TYPE,
                "signal_suffix": CONST.MEDIAN_SUFFIX,
                "fill_method": CONST.MEDIAN_FILL_METHOD,
            },
            context,
        )
    )

    pg_hook.run("\n".join(statements))

    for signal, period_start, cap in pg_hook.get_records(
        f"SELECT signal, period_start, cap FROM {CONST.PIPELINE_ID}.{caps_table_name} "
        "WHERE cap IS NOT NULL ORDER BY signal, period_start"
    ):
        logger.info("sewershed cap", signal=signal, period_start=str(period_start), cap=cap)

    for geo_type, rows in pg_hook.get_records(
        f"SELECT geo_type, count(*) FROM {CONST.PIPELINE_ID}.{long_table_name} GROUP BY geo_type ORDER BY geo_type"
    ):
        logger.info("stage rowcount", step="geomapped", geo_type=geo_type, rows=rows)
    log_rows(pg_hook, CONST.PIPELINE_ID, long_table_name, step="long_total")


@task
def validate_sewershed_coverage(
    aux_table_name: str, sewershed_crosswalk_name: str, crosswalk_table_name: str, **context
):
    """Fail if a sewershed cannot be placed in a county.

    Two cases: the site has no msa_state piece at all (it is not in the delphi_nwss
    sewershed crosswalk, so it has no home state), or counties_served has names but
    none of them matches a delphi_nwss county, so the site fell back to a state-only
    piece. A NULL counties_served, and jurisdictions with no counties in the crosswalk
    (for example GU and VI), are expected and are not reported.
    """
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    unmapped = [
        row[0]
        for row in pg_hook.get_records(
            pg_hook.render_sql(
                SQL_DIR / "unmapped_sewersheds.sql",
                {
                    "pipeline_id": CONST.PIPELINE_ID,
                    "aux_table_name": aux_table_name,
                    "pairs_table_name": f"{sewershed_crosswalk_name}_pairs",
                    "msa_state_geo": CONST.MSA_STATE_GEO,
                    "state_only_piece_prefix": CONST.STATE_ONLY_PIECE_PREFIX,
                    "crosswalk_table_name": crosswalk_table_name,
                },
                context,
            )
        )
    ]
    if unmapped:
        raise AirflowFailException(
            f"{len(unmapped)} sewersheds have no county: they are in no pop-weighted msa or hsa_nci, "
            f"and in the state aggregates only through a state-only piece, if any: {unmapped}"
        )
