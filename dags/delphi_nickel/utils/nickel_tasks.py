"""tasks for delphi_nickel"""

import structlog
from airflow.sdk import task

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_nickel.utils.constants as CONST
from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.pipeline.operators.geomap_operator import run_geomap
from dags.common.pipeline.utils.crosswalk import CROSSWALK_SCHEMA, resolve_crosswalk_table
from dags.common.pipeline.utils.dp_noise import (
    derive_source_secret,
    noise_long_table,
    raise_on_invalid_measures,
)
from dags.common.pipeline.utils.helper_functions import log_rows

logger = structlog.get_logger("nickel_tasks")


@task(pool="postgres_pool")
def nickel_geomapping_county(
    from_table_name: str,
    long_table_name: str,
    source_date_str: str,
    crosswalk_version_id: int,
    **context,
):
    """Crosswalk-aggregate nickel's normalized raw counts from zip to county.

    Writes raw (unsmoothed) counts into long_table_name -- smoothing happens
    afterward, in place on this same table (see calculate_7d_sums in
    nickel.py), rather than here at zip granularity, so a low-provider-count
    geo doesn't have its 7-day smoothing gate independently tripped by each of
    its (thin-reporting) zips at once.

    county is the DP noise anchor: `dp_noise_nickel_table` runs on the
    county-level rows this produces (~3,143 counties, vs ~10,600 zips -- less
    accumulated noise variance for rare/low-volume signals) before
    `nickel_geomapping_other_geos` aggregates the noised county rows up to
    every other published geo.

    One count-like run_geomap call passes ALL the signal x encountertype
    columns as data_col at once, so every signal AND every denominator is
    aggregated in a single scan of the wide normalized table -- replacing
    both the old per-signal loop (which re-geomapped each denominator once
    per paired signal) and an intermediate melt-to-long/pivot-back-wide pair
    (which multiplied the scanned rows 14x just to reuse the long-format
    macro; benched slower). This is safe precisely because the mapping is
    count-like fill-zero: each column's SUM skips its own NULLs
    independently (an implicit zero-fill), and with filter_conditions=TRUE
    no per-signal WHERE couples one column's NULLs to another's rows.
    Numerators are then re-paired with their denominators by melting the
    wide county rows through SIGNAL_ENCOUNTERTYPE_COLUMNS (numerator and
    denominator read row-aligned from the same wide row). The GROUP BY key
    set is every (county, age_group, time_value) reached by ANY zip row, so
    every signal publishes there, zero-filled where the measure itself is
    absent.
    """
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    crosswalk_table_name = resolve_crosswalk_table(pg_hook, CROSSWALK_SCHEMA, crosswalk_version_id)

    ## TODO: Due to poor coverage of this source, it seems misleading to use the fill_ave method.
    ## Only using `fill_zero` keeps numerators and denominators on the same count-like SUM path.
    fill_type = "zero"

    staging_wide = f"nickel_geo_staging_wide_{source_date_str}"

    measure_cols = list(CONST.SIGNAL_ENCOUNTERTYPE_COLUMNS)
    run_geomap(
        pg_hook=pg_hook,
        context=context,
        source=CONST.PIPELINE_ID,
        rate_like=False,
        missing_fill_ave=False,
        from_table_name=from_table_name,
        to_table_name=staging_wide,
        from_code="zip",
        to_code="county",
        data_col=measure_cols,
        data_col_to=measure_cols,
        group_by_cols=["time_value", "age_group"],
        crosswalk_table_name=crosswalk_table_name,
        # TODO workaround for geomapper bug where we're required to
        # provide a filter condition. Must stay column-agnostic (see
        # docstring): a per-signal filter here would couple the columns.
        filter_conditions="TRUE",
        from_geo_col="zip",
    )

    # The pairing map: each published signal read alongside its denominator
    # column from the same wide row. Denominator measures map to themselves
    # and are never published as signals in their own right.
    pairs = ",\n                    ".join(
        f"('{signal}', {signal}, {denom_col})"
        for signal, denom_col in CONST.SIGNAL_ENCOUNTERTYPE_COLUMNS.items()
        if signal != denom_col
    )

    pg_hook.run_template(
        sql=f"""
            INSERT INTO {CONST.PIPELINE_ID}.{long_table_name} (
                signal, geo_type, geo_value, age_group, fill_method, time_value, value, denom
            )
            SELECT
                p.signal, 'county', geo_value, age_group, '{fill_type}', time_value,
                -- map_count_like.sql's SUM(...) returns NULL (not 0) when every
                -- contributing zip is NULL for this measure -- common at county
                -- granularity, where a county may have only a handful of zips --
                -- so a measure can be NULL on a key another measure reached.
                -- Other pipelines rely on that
                -- NULL (e.g. to gate completeness windows), so it can't be fixed
                -- in the shared templates; nickel's own fill_type="zero"
                -- contract is enforced here instead. This is a true daily
                -- zero-fill on raw (pre-smoothing) counts -- "no zip in this
                -- county reported that day" -- not a stand-in for an
                -- insufficient-smoothing-window gate, which runs afterward on
                -- this already-aggregated series instead of per zip.
                COALESCE(p.value, 0), COALESCE(p.denom, 0)
            FROM {CONST.PIPELINE_ID}.{staging_wide}
            CROSS JOIN LATERAL (
                VALUES
                    {pairs}
            ) AS p(signal, value, denom);
        """,
        params={},
        context=context,
    )

    # to_table_name (staging) is truncated every iteration above, so per-signal
    # counts can't be read from it afterwards. The long table's per-signal
    # breakdown (county rows only, since this task writes only county) recovers
    # the same information.
    for signal, rows in pg_hook.get_records(
        f"SELECT signal, count(*) FROM {CONST.PIPELINE_ID}.{long_table_name} WHERE geo_type = 'county' "
        f"GROUP BY signal ORDER BY signal"
    ):
        logger.info("stage rowcount", step="geomapped_county", signal=signal, rows=rows)
    log_rows(pg_hook, CONST.PIPELINE_ID, long_table_name, step="geomapped_county_total")


@task(pool="postgres_pool")
def nickel_geomapping_other_geos(
    long_table_name: str,
    source_date_str: str,
    crosswalk_version_id: int,
    **context,
):
    """Crosswalk-sum the (noised) raw county-level long rows into every other geo.

    Reads the county rows that `nickel_geomapping_county` wrote and
    `dp_noise_nickel_table` noised in place, and SUMs them (count-like) into
    state/msa/hrr/nation. Already long-format, so one run_geomap call per
    target geo covers every signal at once (grouped by signal, age_group,
    time_value) rather than looping per signal as the county geomap does.
    Aggregating already-noised counts is post-processing -- it spends no extra
    privacy budget and averages the noise down.

    Output is still raw (unsmoothed) counts -- nickel.py's
    calculate_7d_sums smooths every geo level produced here in one pass,
    after this task, rather than each zip having been smoothed before
    reaching this aggregation.
    """
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    crosswalk_table_name = resolve_crosswalk_table(pg_hook, CROSSWALK_SCHEMA, crosswalk_version_id)

    for geo_res in CONST.GEOS:
        if geo_res == "county":
            continue

        to_table_name = f"nickel_geoagg_fz__{geo_res}__{source_date_str}"

        run_geomap(
            pg_hook=pg_hook,
            context=context,
            source=CONST.PIPELINE_ID,
            rate_like=False,
            missing_fill_ave=False,
            from_table_name=long_table_name,
            to_table_name=to_table_name,
            from_code="county",
            to_code=geo_res,
            data_col=["value", "denom"],
            data_col_to=["value", "denom"],
            group_by_cols=["time_value", "age_group", "signal"],
            crosswalk_table_name=crosswalk_table_name,
            # long_table_name holds only noised county rows at this point,
            # but scope explicitly in case this task is ever retried after a
            # partial run has already inserted other geos into it.
            filter_conditions="data_table.geo_type = 'county'",
            from_geo_col="geo_value",
        )
        log_rows(pg_hook, CONST.PIPELINE_ID, to_table_name, step=f"geomapped_{geo_res}")

        pg_hook.run_template(
            sql=f"""
                INSERT INTO {CONST.PIPELINE_ID}.{long_table_name} (
                    signal, geo_type, geo_value, age_group, fill_method, time_value, value, denom
                )
                SELECT signal, '{geo_res}', geo_value, age_group, 'zero', time_value, value, denom
                FROM {CONST.PIPELINE_ID}.{to_table_name};
            """,
            params={},
            context=context,
        )

    log_rows(pg_hook, CONST.PIPELINE_ID, long_table_name, step="geomapped_all_geos_total")


@task
def dp_noise_nickel_table(long_table_name: str, **context):
    """Apply PRF-keyed Laplace noise to the county-level signal counts in the long table.

    Runs between `nickel_geomapping_county` and `nickel_geomapping_other_geos`,
    so the long table holds only county rows at this point -- noise is drawn once
    per county (the noise anchor), and aggregation to every other geo resolution
    afterward is noise-free post-processing that averages the noise down.
    Noises every signal in CONST.DP_NOISE_MEASURES (denominator signals and
    unrecognized signals pass through untouched), then writes the noised values
    back. The denom column is never modified -- only the `value` (numerator
    count) column is perturbed.

    The canonical key per row joins DP_KEY_COLS (ascending by
    column name -- see `canonical_key`) plus signal and epsilon:
    `age_group|geo_value|time_value|signal|epsilon`. geo_value is unique across
    geo_types for nickel's geo resolutions (state abbreviations, county FIPS
    codes, MSA codes, HRR codes, "US" don't overlap), so geo_type is not included
    in the key -- moot at noise time regardless, since only county rows exist in
    the table when this runs.

    Writes to a staging table first, then swaps it in under the long table's
    name, so a failure mid-write never leaves the long table half-noised.
    """
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    full_table = f"{CONST.PIPELINE_ID}.{long_table_name}"
    staging_table = f"{CONST.PIPELINE_ID}.{long_table_name}_dp_staging"

    dp_kwargs = dict(
        measure_epsilons=CONST.DP_NOISE_MEASURES,
        # Denominator signals are the only measures allowed through un-noised;
        # any other signal present hard-fails in the pre-flight
        # raise_on_invalid_measures check below.
        passthrough_measures=set(CONST.SIGNAL_ENCOUNTERTYPE_COLUMNS.values()),
        measure_col="signal",
        key_cols=CONST.DP_KEY_COLS,
    )
    noise_sql, params = noise_long_table(
        full_table,
        secret_key=derive_source_secret(CONST.DP_SOURCE_KEY),
        **dp_kwargs,
    )

    # The noise SQL emits only (key_cols, signal, value) plus DP metadata the
    # long schema doesn't carry; join it back to the long table on
    # (key_cols, signal) -- unique here: county rows only, one
    # geo_type/fill_method -- to carry geo_type/fill_method/denom through.
    long_cols = ", ".join(
        f"n.{c}" if c == "value" else f"t.{c}" for c in CONST.LONG_TABLE_COLUMN_TYPES
    )
    join_cond = " AND ".join(f"t.{c} = n.{c}" for c in (*CONST.DP_KEY_COLS, "signal"))

    conn = pg_hook.get_conn()
    try:
        with conn.cursor() as cur:
            raise_on_invalid_measures(cur, full_table, **dp_kwargs)
            cur.execute(f"DROP TABLE IF EXISTS {staging_table}")
            cur.execute(
                f"CREATE TABLE {staging_table} AS "
                f"SELECT {long_cols} FROM {full_table} t JOIN ({noise_sql}) n ON {join_cond}",
                params,
            )
            # Swap the noised staging table in under the long table's name (no
            # constraints to preserve -- the long table has no primary key).
            cur.execute(
                f"DROP TABLE {full_table}; "
                f"ALTER TABLE {staging_table} RENAME TO {long_table_name};"
            )
        conn.commit()
    finally:
        conn.close()
