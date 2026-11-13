"""Factory for the versioned-asset backfill DAG."""

import time
from datetime import datetime

from airflow.sdk import DAG, Asset, Metadata, Param, task

import dags.common.core.constants as GLOBAL_CONST
from dags.common.pipeline.nowcast.dag import run_queue_dag_id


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

    Emits one *versioned_asset* event for each report date in [start_date, end_date]
    returned by *date_query* and each source in *nowcast_configs_by_source*.
    The event carries the source, so only the nowcast DAG with that source runs it.
    *date_query* must accept two ``%s`` positional parameters (start_date, end_date)
    and return one date column.

    With the ``only_missing`` param (default on), emits a date for a source only
    if at least one geo group of a config of that source has not finished it (see
    ``missing_report_dates``). The event then carries those geo groups as
    ``configs``, and the nowcast DAG runs only them; without ``only_missing`` it runs
    every config.  *nowcast_configs_by_source* maps each registry
    source label to the configs of the nowcast DAG with that source.  *preferred_dow* and *training_exclusions* must
    match the downstream nowcast DAG, because they are part of the artifact ID.

    Each emit waits until fewer than ``max_concurrent_pipeline_runs`` nowcast runs
    of its source are active, through ``versioning.run_queue``. The nowcast DAG
    dequeues when its run ends (see ``dequeue_events``).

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
                description="Emit only report dates that some nowcast config has not finished, and run only those configs.",
            ),
            GLOBAL_CONST.MAX_CONCURRENT_PIPELINE_RUNS_KEY: Param(
                10,
                type="integer",
                minimum=1,
                description="Max nowcast runs per source that can be active before the next report date is emitted.",
            ),
        },
    ) as dag_obj:

        @task
        def get_report_events(**context) -> list[dict]:
            from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi

            hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
            rows = hook.get_records(
                date_query,
                parameters=(context["params"]["start_date"], context["params"]["end_date"]),
            )
            report_dates = [str(row[0]) for row in rows]
            if context["params"]["only_missing"]:
                from dags.common.pipeline.nowcast.registry import missing_report_dates

                configs_by_source = missing_report_dates(
                    hook,
                    report_dates,
                    nowcast_configs_by_source,
                    preferred_dow=preferred_dow,
                    training_exclusions=training_exclusions,
                )
            else:
                configs_by_source = {
                    source: {report_date: None for report_date in report_dates} for source in nowcast_configs_by_source
                }

            events = [
                {"report_date": report_date, "source": source, "configs": configs}
                for source, configs_by_date in configs_by_source.items()
                for report_date, configs in configs_by_date.items()
            ]
            return sorted(events, key=lambda event: event["report_date"])

        @task(
            outlets=[versioned_asset],
            max_active_tis_per_dag=1,
            map_index_template="{{ report_date }} {{ source }}",
        )
        def emit_versioned_asset(report_date: str, source: str, configs: list[str] | None, **context):
            from dags.common.asset.utils.helper_functions import enqueue_and_wait_for_capacity

            enqueue_and_wait_for_capacity(
                pg_conn_id=GLOBAL_CONST.PG_CONN_ID,
                dag_id=run_queue_dag_id(pipeline_id),
                sources=[source],
                queue_key=report_date,
                report_ts_nominal=report_date,
                max_concurrent=context["params"][GLOBAL_CONST.MAX_CONCURRENT_PIPELINE_RUNS_KEY],
            )
            extra = {"report_ts_nominal": report_date, "source": source}
            if configs is not None:
                extra["configs"] = configs
            yield Metadata(versioned_asset, extra=extra)
            time.sleep(5)

        emit_versioned_asset.expand_kwargs(get_report_events())

    return dag_obj
