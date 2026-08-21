"""tasks for delphi_nickel"""

from pathlib import Path

import structlog
from airflow.sdk import task

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_nickel.utils.constants as CONST
from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.pipeline.operators.geomap_operator import run_geomap
from dags.common.pipeline.utils.crosswalk import CROSSWALK_SCHEMA, resolve_crosswalk_table
from dags.common.pipeline.utils.dp_noise import (
    NOISE_VAR_SUFFIX,
    derive_source_secret,
    noise_long_table,
    raise_on_invalid_measures,
    resolve_dp_config,
)
from dags.common.pipeline.utils.helper_functions import log_rows

logger = structlog.get_logger("nickel_tasks")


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

    # dp_noise_nickel_table effectively 3-way self-joins this table (the
    # noise CTE reads it twice). Freshly built it has no stats, and the rows=1
    # misestimate turns that into a nested loop over seq scans (~1h observed on
    # sleepcycle's analogous post-process join). Index on the join key + stats.
    pg_hook.run(
        f"CREATE INDEX ON {CONST.PIPELINE_ID}.{county_table_name} (signal, geo_value, time_value, age_group);\n"
        f"ANALYZE {CONST.PIPELINE_ID}.{county_table_name};"
    )

    # Per-signal counts, read back from the county table.
    for signal, rows in pg_hook.get_records(
        f"SELECT signal, count(*) FROM {CONST.PIPELINE_ID}.{county_table_name} GROUP BY signal ORDER BY signal"
    ):
        logger.info("stage rowcount", step="geomapped_county", signal=signal, rows=rows)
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
    already noised, still unsmoothed). See docs/README.md § Wide vs. long, per
    step and § noise_var propagation into the CI.
    """
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    crosswalk_table_name = resolve_crosswalk_table(pg_hook, CROSSWALK_SCHEMA, crosswalk_version_id)

    # Drop-first so a retry after a partial run doesn't duplicate the seeded
    # county rows or any already-inserted other-geo rows.
    pg_hook.run(
        f"DROP TABLE IF EXISTS {CONST.PIPELINE_ID}.{all_geos_table_name}; "
        f"CREATE TABLE {CONST.PIPELINE_ID}.{all_geos_table_name} AS "
        f"SELECT * FROM {CONST.PIPELINE_ID}.{noised_table_name};"
    )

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
            from_table_name=noised_table_name,
            to_table_name=to_table_name,
            from_code="county",
            to_code=geo_res,
            data_col=["value", "denom", "noise_var"],
            data_col_to=["value", "denom", "noise_var"],
            group_by_cols=["time_value", "age_group", "signal"],
            crosswalk_table_name=crosswalk_table_name,
            # TODO workaround for geomapper bug where we're required to
            # provide a filter condition. noised_table_name is never mutated
            # and holds only county rows, so this is just a placeholder.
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
    noise_sql, params = noise_long_table(
        full_table,
        secret_key=derive_source_secret(f"{CONST.DP_SOURCE_KEY_BASE}-{config.key_epoch}"),
        key_version=config.key_version,
        algo=config.algo,
        **dp_kwargs,
    )

    # The noise SQL emits long rows (key_cols, signal, value, provenance), each
    # noised signal's count-space variance riding as its own `<signal>_noise_var`
    # measure row. Nickel's schema is wide over (value, denom, noise_var), so
    # join the noised rows back on (key_cols, signal) -- unique here: one
    # geo_type/fill_method -- and fold each variance row onto its numerator's
    # row (passthrough signals have none -> NULL). The CTE is referenced twice
    # but Postgres materializes it once.
    long_cols = ", ".join(
        "n.value" if c == "value" else "nv.value AS noise_var" if c == "noise_var" else f"t.{c}"
        for c in CONST.LONG_TABLE_COLUMN_TYPES
    )
    join_cond = " AND ".join(f"t.{c} = n.{c}" for c in (*CONST.DP_KEY_COLS, "signal"))
    nv_join_cond = " AND ".join(f"t.{c} = nv.{c}" for c in CONST.DP_KEY_COLS)

    conn = pg_hook.get_conn()
    try:
        with conn.cursor() as cur:
            raise_on_invalid_measures(cur, full_table, **dp_kwargs)
            cur.execute(f"DROP TABLE IF EXISTS {CONST.PIPELINE_ID}.{noised_table_name}")
            cur.execute(
                f"CREATE TABLE {CONST.PIPELINE_ID}.{noised_table_name} AS "
                f"WITH n AS ({noise_sql}) "
                f"SELECT {long_cols} FROM {full_table} t "
                f"JOIN n ON {join_cond} "
                f"LEFT JOIN n nv ON {nv_join_cond} AND nv.signal = t.signal || '{NOISE_VAR_SUFFIX}'",
                params,
            )
            # Fresh table, no stats; nickel_geomapping_other_geos joins it
            # to the crosswalk six times (once per target geo).
            cur.execute(f"ANALYZE {CONST.PIPELINE_ID}.{noised_table_name}")
        conn.commit()
    finally:
        conn.close()

    log_rows(pg_hook, CONST.PIPELINE_ID, noised_table_name, step="noised")
