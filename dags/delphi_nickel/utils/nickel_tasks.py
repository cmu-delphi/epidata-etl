"""tasks for delphi_nickel"""

from airflow.sdk import task

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_nickel.utils.constants as CONST
from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.pipeline.operators.geomap_operator import run_geomap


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

    ## TODO: Due to poor coverage of this source, it seems misleading to use the fill_ave method.
    ## Only using `fill_zero` also lets us map over two columns (signal and denominator) at the same time.
    ## Incorporating `fill_ave` would require us to do a post-geomap self-join to connect numerators and denominators in a convenient way.
    fill_type = "zero"
    short_fill = f"_f{fill_type[0]}"

    for geo_res in CONST.GEOS:
        if geo_res in ["nation", "hhs", "state"]:
            from_code = "state"
            from_geo_col = "state"
        else:
            # "hrr", "msa", "county"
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
                group_by_cols=["time_value"],
                crosswalk_version_id=crosswalk_version_id,
                # TODO workaround for geomapper bug where we're required to
                # provide a filter condition.
                filter_conditions="TRUE",
                from_geo_col=from_geo_col,
            )

            pg_hook.run_template(
                sql=f"""
                    INSERT INTO {CONST.PIPELINE_ID}.{long_table_name} (
                        signal, geo_type, geo_value, fill_method, time_value, value, denom
                    )
                    SELECT '{signal}', '{geo_res}', geo_value, '{fill_type}', time_value, value, denom
                    FROM {CONST.PIPELINE_ID}.{to_table_name};
                """,
                params={},
                context=context,
            )
