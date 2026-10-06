"""Factory for the versioned-asset backfill DAG."""

import time
from datetime import datetime

from airflow.sdk import DAG, Asset, Metadata, Param, task

import dags.common.core.constants as GLOBAL_CONST


def make_versioned_asset_backfill_dag(
    pipeline_id: str,
    versioned_asset: Asset,
    date_query: str,
    nowcast_configs_by_source: dict[str, list[dict]],
    preferred_dow: str,
    training_exclusions: list[dict] | None = None,
    extra_tags: list[str] | None = None,
) -> DAG:
    """Return a ``{pipeline_id}_nowcast_backfill`` DAG object.

    Emits *versioned_asset* events for each report date in [start_date, end_date]
    returned by *date_query*.  *date_query* must accept two ``%s`` positional
    parameters (start_date, end_date) and return one date column.

    With the ``only_missing`` param (default on), emits only the dates that at
    least one config has not attempted yet (see
    ``missing_report_dates``).  *nowcast_configs_by_source* maps each registry
    source label to the configs of the nowcast DAG with that source.  *preferred_dow* and *training_exclusions* must
    match the downstream nowcast DAG, because they are part of the artifact ID.

    Assign the return value to a module-level variable so Airflow's file
    scanner can discover it.
    """
    tags = [
        GLOBAL_CONST.TAG_BACKFILL,
        GLOBAL_CONST.TAG_ASSET_CONSUMER,
        pipeline_id,
    ] + (extra_tags or [])

    with DAG(
        dag_id=f"{pipeline_id}_nowcast_backfill",
        schedule=None,
        start_date=datetime(2020, 2, 1),
        catchup=False,
        tags=tags,
        params={
            "start_date": Param(type="string", format="date"),
            "end_date": Param(type="string", format="date"),
            "only_missing": Param(
                type="boolean",
                default=True,
                description="Emit only report dates that some nowcast config has not attempted.",
            ),
        },
    ) as dag_obj:

        @task
        def get_report_dates(**context) -> list[str]:
            from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi

            hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
            rows = hook.get_records(
                date_query,
                parameters=(context["params"]["start_date"], context["params"]["end_date"]),
            )
            report_dates = [str(row[0]) for row in rows]
            if not context["params"]["only_missing"]:
                return report_dates

            from dags.common.pipeline.nowcast.registry import missing_report_dates

            return missing_report_dates(
                hook,
                report_dates,
                nowcast_configs_by_source,
                preferred_dow=preferred_dow,
                training_exclusions=training_exclusions,
            )

        @task(
            outlets=[versioned_asset],
            max_active_tis_per_dag=1,
            map_index_template="{{ report_date }}",
        )
        def emit_versioned_asset(report_date: str):
            yield Metadata(versioned_asset, extra={"report_ts_nominal": report_date})
            time.sleep(5)

        emit_versioned_asset.expand(report_date=get_report_dates())

    return dag_obj
