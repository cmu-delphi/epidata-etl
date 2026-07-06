"""tasks for delphi_nickel"""

from airflow.sdk import task

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_nickel.utils.constants as CONST
from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.pipeline.operators.geomap_operator import run_geomap
from dags.common.pipeline.utils.crosswalk import CROSSWALK_SCHEMA, resolve_crosswalk_table


@task(pool="postgres_pool")
def nickel_geomapping(
    from_table_name: str,
    long_table_name: str,
    source_date_str: str,
    crosswalk_version_id: int,
    **context,
):
    """Perform all nickel geomapping operations in a single task.

    Loops over GEOS x SIGNAL_ENCOUNTERTYPE_COLUMNS, geomapping numerator and
    denominator together (count-like, zero-fill), then inserts results into the
    long table.
    """
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    crosswalk_table_name = resolve_crosswalk_table(pg_hook, CROSSWALK_SCHEMA, crosswalk_version_id)

    ## TODO: Due to poor coverage of this source, it seems misleading to use the fill_ave method.
    ## Only using `fill_zero` also lets us map over two columns (signal and denominator) at the same time.
    ## Incorporating `fill_ave` would require us to do a post-geomap self-join to connect numerators and denominators in a convenient way.
    fill_type = "zero"
    short_fill = f"_f{fill_type[0]}"

    for geo_res in CONST.GEOS:
        # The crosswalk is built from zip-level source data, so zip is the only
        # available from_code for all geo resolutions (including state, nation,
        # hhs). Using state as from_code fails because:
        #   1. There are no state→state pairs in the crosswalk.
        #   2. The crosswalk stores state abbreviations in lowercase ('ca'),
        #      while the nickel source data uses uppercase ('CA').
        from_code = "zip"
        from_geo_col = "zip"

        for signal, denom_col in CONST.SIGNAL_ENCOUNTERTYPE_COLUMNS.items():
            # Denominator columns are already aggregated as part of their paired
            # primary column; skip self-mappings.
            if signal == denom_col:
                continue

            to_table_name = f"{signal}{short_fill}__{geo_res}__{source_date_str}"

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
                data_col=[signal, denom_col],
                data_col_to=["value", "denom"],
                group_by_cols=["time_value", "age_group"],
                crosswalk_table_name=crosswalk_table_name,
                # TODO workaround for geomapper bug where we're required to
                # provide a filter condition.
                filter_conditions="TRUE",
                from_geo_col=from_geo_col,
            )

            pg_hook.run_template(
                sql=f"""
                    INSERT INTO {CONST.PIPELINE_ID}.{long_table_name} (
                        signal, geo_type, geo_value, age_group, fill_method, time_value, value, denom
                    )
                    SELECT '{signal}', '{geo_res}', geo_value, age_group, '{fill_type}', time_value, value, denom
                    FROM {CONST.PIPELINE_ID}.{to_table_name};
                """,
                params={},
                context=context,
            )
