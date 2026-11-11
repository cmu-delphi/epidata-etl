"""tasks for delphi_nickel"""

import csv
from pathlib import Path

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


def _source_time(source_date: str) -> str:
    """YYYYMMDD source_date -> ISO date, for resolve_dp_config."""
    return f"{source_date[:4]}-{source_date[4:6]}-{source_date[6:8]}"


def read_keep_keys() -> list[tuple[str, str, str, str]]:
    """Published censored-geo series as (geo_type, geo_value, signal, age_group), from geo_keep_list.csv."""
    with CONST.KEEP_GEOS_LIST_PATH.open(newline="") as keep_file:
        return [
            (row["geo_type"], row["geo_value"], row["signal"], row["age_group"]) for row in csv.DictReader(keep_file)
        ]


def raise_on_non_nested_geos(pg_hook: PostgresHookDelphi, crosswalk_table_name: str, nested_geos: list[str]) -> None:
    """Fail unless every state maps whole (weight 1) to one geo of each nested type.

    Only then does aggregating from the state table equal aggregating from county.
    """
    non_nested = pg_hook.get_records(
        f"""
        WITH states AS (
            SELECT DISTINCT to_val AS state
            FROM {crosswalk_table_name}_pairs
            WHERE from_type = 'county' AND to_type = 'state'
        )
        SELECT nested.to_type, count(*)
        FROM states
        CROSS JOIN unnest(%(nested_geos)s::text[]) AS nested(to_type)
        LEFT JOIN {crosswalk_table_name}_pairs pairs
            ON pairs.from_type = 'state' AND pairs.to_type = nested.to_type AND pairs.from_val = states.state
        LEFT JOIN {crosswalk_table_name}_geo_pop geo_pop
            ON geo_pop.geo_type = 'state' AND geo_pop.geo_val = states.state
        WHERE pairs.from_val IS NULL OR geo_pop.pop IS DISTINCT FROM pairs.pop
        GROUP BY nested.to_type
        """,
        parameters={"nested_geos": list(nested_geos)},
    )
    if non_nested:
        raise ValueError(
            f"{crosswalk_table_name}: states not nested whole, as (to_type, count): {non_nested}; "
            "remove these geos from CONST.STATE_NESTED_GEOS"
        )


@task(pool="postgres_pool")
def nickel_geomapping_county(
    from_table_name: str,
    county_table_name: str,
    table_suffix: str,
    crosswalk_version_id: int,
    **context,
):
    """Aggregate the normalized zip counts to county in one wide run_geomap call.

    County is the DP noise anchor; see docs/README.md § Step ordering.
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

    # Write-once intermediate: autovacuum would compete with the reads that
    # follow. ANALYZE by hand instead.
    pg_hook.run(f"ALTER TABLE {CONST.PIPELINE_ID}.{county_table_name} SET (autovacuum_enabled = false);")

    crosswalk_table_name = resolve_crosswalk_table(pg_hook, CROSSWALK_SCHEMA, crosswalk_version_id)

    # fill_zero, not fill_ave: see docs/README.md § Assumptions and contracts.
    fill_type = "zero"

    staging_wide = f"nickel_geo_staging_wide_{table_suffix}"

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
        # TODO run_geomap requires a filter. Keep it column-agnostic; a
        # per-signal filter would couple the columns.
        filter_conditions="TRUE",
        from_geo_col="zip",
    )

    # (signal, numerator column, denominator column) per published signal.
    # Denominators map to themselves and get no row.
    pairs = ",\n                    ".join(
        f"('{signal}', {signal}, {denom_col})"
        for signal, denom_col in CONST.SIGNAL_ENCOUNTERTYPE_COLUMNS.items()
        if signal != denom_col
    )

    # Convert to standard long format with geo, fill, signal, etc labels for each row.
    pg_hook.run_template(
        sql=f"""
            INSERT INTO {CONST.PIPELINE_ID}.{county_table_name} (
                signal, geo_type, geo_value, age_group, fill_method, time_value, value, denom
            )
            SELECT
                p.signal, 'county', geo_value, age_group, '{fill_type}', time_value,
                -- map_count_like.sql returns NULL for an all-NULL group; zero-fill it.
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

    # Drop covid data falling before cutoff date (approximately start of the covid pandemic).
    # Although we get values before that, they're either errors in reporting or complete noise.
    # This is the only place we need to apply this filter, since all other geos are
    # derived from the county table.
    pg_hook.run_template(
        sql=f"""
            DELETE FROM {CONST.PIPELINE_ID}.{county_table_name} WHERE
            starts_with(signal, "covid") and time_value < '{CONST.COVID_REFERENCE_DATE_CUTOFF}'::DATE - INTERVAL '{CONST.WARMUP_DAYS} DAYS'
        """,
        params={},
        context=context,
    )

    # Index + stats for the DP step's self-joins on the key.
    pg_hook.run(
        f"CREATE INDEX ON {CONST.PIPELINE_ID}.{county_table_name} (signal, geo_value, time_value, age_group);\n"
        f"ANALYZE {CONST.PIPELINE_ID}.{county_table_name};"
    )

    # Staging rows == rows per signal.
    log_rows(pg_hook, CONST.PIPELINE_ID, staging_wide, step="geomapped_county_per_signal")
    log_rows(pg_hook, CONST.PIPELINE_ID, county_table_name, step="geomapped_county_total")


@task(pool="postgres_pool")
def nickel_geomapping_other_geos(
    noised_table_name: str,
    all_geos_table_name: str,
    table_suffix: str,
    crosswalk_version_id: int,
    **context,
):
    """Sum the noised county rows into every other geo; pass only published series on to smoothing.

    State-nested geos aggregate the state table. See docs/README.md § Nested
    geos and § Only published series are smoothed.
    """
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    crosswalk_table_name = resolve_crosswalk_table(pg_hook, CROSSWALK_SCHEMA, crosswalk_version_id)
    raise_on_non_nested_geos(pg_hook, crosswalk_table_name, CONST.STATE_NESTED_GEOS)

    keep_keys = read_keep_keys()
    keep_keys_values = ", ".join(
        f"('{geo_type}', '{geo_value}', '{signal}', '{age_group}')"
        for geo_type, geo_value, signal, age_group in keep_keys
    )

    def published_series(geo_type_sql: str) -> str:
        """Keep-list filter for a censored geo's rows."""
        if not keep_keys:
            return "FALSE"
        return f"({geo_type_sql}, geo_value, signal, age_group) IN (VALUES {keep_keys_values})"

    # Drop first so a retry does not duplicate rows.
    pg_hook.run(
        f"DROP TABLE IF EXISTS {CONST.PIPELINE_ID}.{all_geos_table_name}; "
        f"CREATE TABLE {CONST.PIPELINE_ID}.{all_geos_table_name} WITH (autovacuum_enabled = false) AS "
        f"SELECT * FROM {CONST.PIPELINE_ID}.{noised_table_name} WHERE {published_series('geo_type')};"
    )

    def geoagg_table_name(geo_res: str) -> str:
        return f"nickel_geoagg_fz__{geo_res}__{table_suffix}"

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
            # TODO run_geomap requires a filter; none is needed here.
            filter_conditions="TRUE",
            from_geo_col="geo_value",
        )
        log_rows(pg_hook, CONST.PIPELINE_ID, to_table_name, step=f"geomapped_{geo_res}")

        where = "" if geo_res in CONST.UNCENSORED_GEOS else "WHERE " + published_series(f"'{geo_res}'")
        pg_hook.run_template(
            sql=f"""
                INSERT INTO {CONST.PIPELINE_ID}.{all_geos_table_name} (
                    signal, geo_type, geo_value, age_group, fill_method, time_value, value, denom, noise_var
                )
                SELECT signal, '{geo_res}', geo_value, age_group, 'zero', time_value, value, denom, noise_var
                FROM {CONST.PIPELINE_ID}.{to_table_name}
                {where};
            """,
            params={},
            context=context,
        )

    # Stats for the smoother; autovacuum is off.
    pg_hook.run(f"ANALYZE {CONST.PIPELINE_ID}.{all_geos_table_name};")
    log_rows(pg_hook, CONST.PIPELINE_ID, all_geos_table_name, step="all_geos_published_series")


@task
def dp_noise_nickel_table(county_table_name: str, noised_table_name: str, source_date: str, **context):
    """Add PRF-keyed Laplace noise to the daily county counts, into a new table.

    Daily county rows are where Δ=1 holds. The noise runs in-database via
    pgcrypto (dp_noise.py). See docs/README.md § Differential privacy.
    """
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    full_table = f"{CONST.PIPELINE_ID}.{county_table_name}"

    config = resolve_dp_config(CONST.DP_CONFIGS, _source_time(source_date))
    dp_kwargs = dict(
        measure_epsilons=config.measure_epsilons,
        # Only denominators and UNNOISED_MEASURES pass un-noised; anything
        # else fails raise_on_invalid_measures.
        passthrough_measures=set(CONST.SIGNAL_ENCOUNTERTYPE_COLUMNS.values()) | CONST.UNNOISED_MEASURES,
        measure_col="signal",
        key_cols=CONST.DP_KEY_COLS,
    )
    noise_sql, params = noise_long_table(
        full_table,
        secret_key=derive_source_secret(f"{CONST.get_dp_source_key_base()}-{config.key_epoch}"),
        key_version=config.key_version,
        algo=config.algo,
        **dp_kwargs,
    )

    # noise_long_table emits long rows plus a <signal>_noise_var row per noised
    # row; join both back onto the county rows to keep denom.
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
                f"CREATE TABLE {CONST.PIPELINE_ID}.{noised_table_name} WITH (autovacuum_enabled = false) AS "
                f"WITH n AS ({noise_sql}) "
                f"SELECT {long_cols} FROM {full_table} t "
                f"JOIN n ON {join_cond} "
                f"LEFT JOIN n nv ON {nv_join_cond} AND nv.signal = t.signal || '{NOISE_VAR_SUFFIX}'",
                params,
            )
            # Stats for the other-geos crosswalk joins.
            cur.execute(f"ANALYZE {CONST.PIPELINE_ID}.{noised_table_name}")
        conn.commit()
    finally:
        conn.close()

    log_rows(pg_hook, CONST.PIPELINE_ID, noised_table_name, step="noised")
