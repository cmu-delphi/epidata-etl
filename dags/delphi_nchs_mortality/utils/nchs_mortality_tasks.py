"""various sub-tasks for nchs_mortality"""

from pathlib import Path

from airflow.sdk import task

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_nchs_mortality.utils.constants as CONST
from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.pipeline.utils.helper_functions import get_table_columns, log_rows, log_signal_breakdown


@task
def normalize_nchs_mortality_table(
    from_table_name: str, to_table_name: str, crosswalk_table_name: str, **context
) -> None:
    """Convert from load table to normalized wide state/nation table in the database."""
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    present_columns = get_table_columns(pg_hook, from_table_name, CONST.PIPELINE_ID)

    # Unlike NHSN (which silently drops missing schema_map columns since main
    # and prelim carry different subsets), a missing column here means the
    # upstream schema drifted -- fail loudly rather than silently narrowing.
    needed_columns = [src for src, _, _ in CONST.SCHEMA_MAP] + ["week_ending_date", "state", "group"]
    missing_columns = [col for col in needed_columns if col not in present_columns]
    if missing_columns:
        raise ValueError(
            f"nchs_mortality: raw table {from_table_name} is missing expected columns {missing_columns}. "
            f"Needed: {needed_columns}. Available: {present_columns}."
        )

    pg_hook.run_template(
        sql=Path("include/sql/nchs_mortality/normalize_nchs_mortality_table.sql"),
        params={
            "source": CONST.PIPELINE_ID,
            "from_table_name": from_table_name,
            "to_table_name": to_table_name,
            "schema_map": CONST.SCHEMA_MAP,
            "crosswalk_table_name": crosswalk_table_name,
        },
        context=context,
    )
    # pull_nchs_mortality_from_s3 is a shared S3ToPostgresOperator we don't
    # modify, so log the raw table's count here, at the start of the next
    # pg_hook task.
    log_rows(pg_hook, CONST.PIPELINE_ID, from_table_name, step="raw_loaded")
    log_rows(pg_hook, CONST.PIPELINE_ID, to_table_name, step="normalized")


@task(pool="postgres_pool")
def build_long_table(from_table_name: str, to_table_name: str, crosswalk_table_name: str, **context) -> None:
    """Melt the normalized wide table into the long signal table."""
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    pg_hook.run_template(
        sql=Path("include/sql/nchs_mortality/build_long_table.sql"),
        params={
            "source": CONST.PIPELINE_ID,
            "from_table_name": from_table_name,
            "to_table_name": to_table_name,
            "count_signals": CONST.COUNT_SIGNALS,
            "ratio_signals": CONST.RATIO_SIGNALS,
            "incidence_base": CONST.INCIDENCE_BASE,
            "crosswalk_table_name": crosswalk_table_name,
        },
        context=context,
    )
    log_signal_breakdown(pg_hook, CONST.PIPELINE_ID, to_table_name, step="long")
    log_rows(pg_hook, CONST.PIPELINE_ID, to_table_name, step="long_total")
