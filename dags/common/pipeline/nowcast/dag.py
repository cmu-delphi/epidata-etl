"""Factory for the nowcast DAG."""

from datetime import datetime
from pathlib import Path

from airflow.sdk import DAG, Asset, task

import dags.common.core.constants as GLOBAL_CONST


def make_nowcast_dag(
    pipeline_id: str,
    versioned_asset: Asset,
    nowcast_configs: list[dict],
    versioned_table: str,
    preferred_dow: str,
    lookback_days: int,
    training_exclusions: list[dict] | None = None,
    extra_tags: list[str] | None = None,
    dag_id_suffix: str | None = None,
    source: str | None = None,
) -> DAG:
    """Return a ``{pipeline_id}_nowcast`` DAG object.

    Triggered by *versioned_asset* events; runs each config in *nowcast_configs*
    via the nowcast R image on Docker (local) or Kubernetes (non-local).

    Assign the return value to a module-level variable so Airflow's file
    scanner can discover it.
    """
    tags = [GLOBAL_CONST.TAG_ASSET_CONSUMER, pipeline_id] + (extra_tags or [])
    versioned_schema = f"{pipeline_id}_versioned"

    _dag_id = f"{pipeline_id}_{dag_id_suffix}_nowcast" if dag_id_suffix else f"{pipeline_id}_nowcast"
    with DAG(
        dag_id=_dag_id,
        schedule=[versioned_asset],
        start_date=datetime(2020, 2, 1),
        catchup=False,
        tags=tags,
        max_active_runs=1000,
    ) as dag_obj:

        @task(inlets=[versioned_asset], multiple_outputs=True)
        def resolve_config(**context):
            from airflow.exceptions import AirflowSkipException

            from dags.common.pipeline.utils.helper_functions import (
                get_asset_metadata,
                print_asset_metadata,
            )

            triggering_asset_events = context["triggering_asset_events"]
            print_asset_metadata(triggering_asset_events, versioned_asset)
            asset_metadata = get_asset_metadata(triggering_asset_events, versioned_asset)

            if source is not None:
                event_source = asset_metadata.get("source")
                if event_source is not None and event_source != source:
                    raise AirflowSkipException(
                        f"asset source '{event_source}' != configured source '{source}' — skipping"
                    )

            return {"report_ts_nominal": asset_metadata["report_ts_nominal"]}

        @task
        def init_nowcast_registry():
            from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi
            from dags.common.pipeline.task_groups.versioning import grant_schema_permissions

            hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
            hook.run_locked(
                Path("include/sql/nowcasting/init_registry_check.sql").read_text(),
                Path("include/sql/nowcasting/init_registry_ddl.sql").read_text(),
                name="init_nowcast_registry",
            )
            hook.run(f"CREATE SCHEMA IF NOT EXISTS {pipeline_id}_nowcasts")
            grant_schema_permissions(hook, dag_schema=pipeline_id, schema_kind="nowcasts")

        @task(
            pool="nowcast_containers",
            map_index_template="{{ nowcast_config['model'] }}__{{ nowcast_config['signal'] }}",
        )
        def run_nowcast(nowcast_config: dict, report_ts_nominal: str, **context):
            from dags.common.pipeline.utils.nowcast_container import run_nowcast_container

            run_nowcast_container(
                pipeline_id,
                nowcast_config,
                report_ts_nominal,
                versioned_schema=versioned_schema,
                versioned_table=versioned_table,
                preferred_dow=preferred_dow,
                lookback_days=lookback_days,
                training_exclusions=training_exclusions,
                context=context,
                source=source,
            )

        config = resolve_config()
        registry_ready = init_nowcast_registry()
        expanded = run_nowcast.partial(report_ts_nominal=config["report_ts_nominal"]).expand(
            nowcast_config=nowcast_configs
        )
        registry_ready >> expanded

    return dag_obj
