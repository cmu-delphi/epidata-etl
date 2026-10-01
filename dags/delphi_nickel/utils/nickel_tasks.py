"""tasks for delphi_nickel"""

from pathlib import Path

from airflow.sdk import task

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_nickel.utils.constants as CONST
from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.pipeline.operators.geomap_operator import run_geomap
from dags.common.pipeline.utils.crosswalk import CROSSWALK_SCHEMA, resolve_crosswalk_table
from dags.common.pipeline.utils.dp_noise import (
    derive_source_secret,
    noise_measure_rows,
    raise_on_invalid_measures,
    resolve_dp_config,
)
from dags.common.pipeline.utils.helper_functions import log_rows


def _source_time(source_date: str) -> str:
    """ISO date from the asset source_date (YYYYMMDD) for DP config resolution
    (see CONST.DP_CONFIGS / resolve_dp_config)."""
    return f"{source_date[:4]}-{source_date[4:6]}-{source_date[6:8]}"


@task(pool="postgres_pool")
def nickel_geomapping_county(
    from_table_name: str,
    county_table_name: str,
    source_date_str: str,
    crosswalk_version_id: int,
    **context,
):
    """Crosswalk-aggregate nickel's normalized raw counts from zip to county.

    Writes raw (unsmoothed) counts; county is the DP noise anchor. One wide
    run_geomap call covers every signal/denominator column at once. See
    docs/README.md § Wide vs. long, per step and § Step ordering.
    """
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)

    pg_hook.run_template(
        sql=Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/common/create_and_overwrite_tables.sql"),
        params={
            "source": CONST.PIPELINE_ID,
            "table_name": county_table_name,
            "columns": CONST.LONG_TABLE_COLUMN_TYPES,
            # No primary key -- see docs/README.md § Assumptions and contracts.
            "overwrite": True,
        },
        context=context,
    )

    # Autovacuum is off on nickel's write-once intermediates: an
    # insert-triggered vacuum of ~57M rows otherwise competes with the reads
    # that follow. Each is ANALYZEd by hand where a later join needs stats.
    pg_hook.run(f"ALTER TABLE {CONST.PIPELINE_ID}.{county_table_name} SET (autovacuum_enabled = false);")

    crosswalk_table_name = resolve_crosswalk_table(pg_hook, CROSSWALK_SCHEMA, crosswalk_version_id)

    # fill_zero, not fill_ave: see docs/README.md § Assumptions and contracts.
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
            INSERT INTO {CONST.PIPELINE_ID}.{county_table_name} (
                signal, geo_type, geo_value, age_group, fill_method, time_value, value, denom
            )
            SELECT
                p.signal, 'county', geo_value, age_group, '{fill_type}', time_value,
                -- Enforces nickel's own zero-fill contract on
                -- map_count_like.sql's NULL output -- see docs/README.md
                -- § Assumptions and contracts ("fill-zero, not fill-average").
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

    # Fresh table, no stats. dp_noise_nickel_table reads it in one scan
    # (no self-join), so it needs stats but no index.
    pg_hook.run(f"ANALYZE {CONST.PIPELINE_ID}.{county_table_name};")

    # Every signal gets one row per wide staging row, so the staging count is
    # the per-signal count.
    log_rows(pg_hook, CONST.PIPELINE_ID, staging_wide, step="geomapped_county_per_signal")
    log_rows(pg_hook, CONST.PIPELINE_ID, county_table_name, step="geomapped_county_total")


@task(pool="postgres_pool")
def nickel_geomapping_other_geos(
    noised_table_name: str,
    all_geos_table_name: str,
    source_date_str: str,
    crosswalk_version_id: int,
    **context,
):
    """Crosswalk-sum the noised county-level rows into every other geo.

    Seeds the all-geos table with the noised county rows, then does one
    run_geomap call per target geo, SUMming value/denom/noise_var (count-like,
    already noised, still unsmoothed). Geos nested in states aggregate the
    state rows, not the county rows. See docs/README.md § Wide vs. long, per
    step, § Nested geos, and § noise_var propagation into the CI.
    """
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    crosswalk_table_name = resolve_crosswalk_table(pg_hook, CROSSWALK_SCHEMA, crosswalk_version_id)

    # Drop-first so a retry after a partial run doesn't duplicate the seeded
    # county rows or any already-inserted other-geo rows.
    pg_hook.run(
        f"DROP TABLE IF EXISTS {CONST.PIPELINE_ID}.{all_geos_table_name}; "
        f"CREATE TABLE {CONST.PIPELINE_ID}.{all_geos_table_name} WITH (autovacuum_enabled = false) AS "
        f"SELECT * FROM {CONST.PIPELINE_ID}.{noised_table_name};"
    )

    def geoagg_table_name(geo_res: str) -> str:
        return f"nickel_geoagg_fz__{geo_res}__{source_date_str}"

    from_county = [geo for geo in CONST.GEOS if geo != "county" and geo not in CONST.STATE_NESTED_GEOS]
    # State first: the nested geos read its output table.
    for geo_res in from_county + CONST.STATE_NESTED_GEOS:
        from_code, from_table_name = (
            ("state", geoagg_table_name("state"))
            if geo_res in CONST.STATE_NESTED_GEOS
            else ("county", noised_table_name)
        )
        to_table_name = geoagg_table_name(geo_res)

        run_geomap(
            pg_hook=pg_hook,
            context=context,
            source=CONST.PIPELINE_ID,
            rate_like=False,
            missing_fill_ave=False,
            from_table_name=from_table_name,
            to_table_name=to_table_name,
            from_code=from_code,
            to_code=geo_res,
            data_col=["value", "denom", "noise_var"],
            data_col_to=["value", "denom", "noise_var"],
            group_by_cols=["time_value", "age_group", "signal"],
            crosswalk_table_name=crosswalk_table_name,
            # TODO workaround for geomapper bug where we're required to
            # provide a filter condition. The source tables are never mutated
            # and hold only from_code rows, so this is just a placeholder.
            filter_conditions="TRUE",
            from_geo_col="geo_value",
        )
        log_rows(pg_hook, CONST.PIPELINE_ID, to_table_name, step=f"geomapped_{geo_res}")

        pg_hook.run_template(
            sql=f"""
                INSERT INTO {CONST.PIPELINE_ID}.{all_geos_table_name} (
                    signal, geo_type, geo_value, age_group, fill_method, time_value, value, denom, noise_var
                )
                SELECT signal, '{geo_res}', geo_value, age_group, 'zero', time_value, value, denom, noise_var
                FROM {CONST.PIPELINE_ID}.{to_table_name};
            """,
            params={},
            context=context,
        )

    log_rows(pg_hook, CONST.PIPELINE_ID, all_geos_table_name, step="geomapped_all_geos_total")


@task
def dp_noise_nickel_table(county_table_name: str, noised_table_name: str, source_date: str, **context):
    """Apply PRF-keyed Laplace noise to the DAILY county-level signal counts.

    Runs between the two geomap tasks, so only DAILY county rows are noised
    (Δ=1 holds there). See docs/README.md § Differential privacy. Reads the
    county table and materializes a fresh noised table; it never touches the
    county table's rows in place.

    The noise runs in-database via pgcrypto (dp_noise.py; the secret key
    travels only as a bind parameter) -- see docs/DIFFERENTIAL_PRIVACY.md
    appendix "The pgcrypto SQL implementation".
    """
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    full_table = f"{CONST.PIPELINE_ID}.{county_table_name}"

    config = resolve_dp_config(CONST.DP_CONFIGS, _source_time(source_date))
    dp_kwargs = dict(
        measure_epsilons=config.measure_epsilons,
        # Denominator signals (and any deliberately un-noised signals) are the only
        # measures allowed through un-noised; any other signal present hard-fails
        # in the pre-flight raise_on_invalid_measures check below.
        passthrough_measures=set(CONST.SIGNAL_ENCOUNTERTYPE_COLUMNS.values()) | CONST.UNNOISED_MEASURES,
        measure_col="signal",
        key_cols=CONST.DP_KEY_COLS,
    )
    # One pass over the county rows: each keeps its denom and gets its noised
    # value plus its count-space variance as noise_var (NULL for passthrough
    # signals). Same noise as noise_long_table, without its 2x-row CTE and the
    # sorted self-joins that folded it back onto the wide rows.
    noise_sql, params = noise_measure_rows(
        full_table,
        secret_key=derive_source_secret(f"{CONST.DP_SOURCE_KEY_BASE}-{config.key_epoch}"),
        select_cols=[c for c in CONST.LONG_TABLE_COLUMN_TYPES if c not in ("value", "noise_var")],
        algo=config.algo,
        **dp_kwargs,
    )

    conn = pg_hook.get_conn()
    try:
        with conn.cursor() as cur:
            raise_on_invalid_measures(cur, full_table, **dp_kwargs)
            cur.execute(f"DROP TABLE IF EXISTS {CONST.PIPELINE_ID}.{noised_table_name}")
            cur.execute(
                f"CREATE TABLE {CONST.PIPELINE_ID}.{noised_table_name} WITH (autovacuum_enabled = false) AS "
                f"SELECT {', '.join(CONST.LONG_TABLE_COLUMN_TYPES)} FROM ({noise_sql}) noised",
                params,
            )
            # Fresh table, no stats; nickel_geomapping_other_geos joins it
            # to the crosswalk six times (once per target geo).
            cur.execute(f"ANALYZE {CONST.PIPELINE_ID}.{noised_table_name}")
        conn.commit()
    finally:
        conn.close()

    log_rows(pg_hook, CONST.PIPELINE_ID, noised_table_name, step="noised")
