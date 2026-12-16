"""Factory for the nowcast DAG."""

import hashlib
import json
import logging
from datetime import datetime, timedelta
from pathlib import Path

from airflow.sdk import DAG, Asset, task, teardown

import dags.common.core.constants as GLOBAL_CONST

logger = logging.getLogger(__name__)


def run_queue_dag_id(pipeline_id: str) -> str:
    """Return the ``versioning.run_queue`` dag_id of the nowcast backfill DAG and the nowcast DAGs of *pipeline_id*."""
    return f"{pipeline_id}_nowcast"


def events_for_source(event_extras: list[dict], source: str | None) -> list[dict]:
    """Return the extras in *event_extras* that are for *source*. Events without a ``source`` match all sources."""
    return [extra for extra in event_extras if source is None or extra.get("source") in (None, source)]


def latest_event_for_source(event_extras: list[dict], source: str | None) -> dict | None:
    """Return the extra of the last event in *event_extras* that is for *source*, or None if there is none.

    Airflow puts all events since the previous run into one run (for example, after
    the DAG was paused). Only the latest event runs; use the nowcast backfill DAG
    with ``only_missing`` to run the dropped report dates.
    """
    matching = events_for_source(event_extras, source)
    if len(matching) > 1:
        logger.warning(
            "%d events for source %s; running only the latest. Dropped report dates: %s",
            len(matching),
            source,
            [extra.get("report_ts_nominal") for extra in matching[:-1]],
        )
    return matching[-1] if matching else None


def dequeue_events(hook, pipeline_id: str, event_extras: list[dict], source: str | None) -> None:
    """Delete the ``versioning.run_queue`` entries of the events in *event_extras* that are for *source*.

    The nowcast backfill DAG adds these entries to limit how many nowcast runs are active.
    Events that ``latest_event_for_source`` dropped are also deleted, because they do not run.
    """
    from dags.common.asset.utils.helper_functions import remove_from_run_queue

    matching = events_for_source(event_extras, source)
    if not matching or hook.get_first("SELECT to_regclass('versioning.run_queue')")[0] is None:
        return
    for extra in matching:
        remove_from_run_queue(hook, run_queue_dag_id(pipeline_id), extra.get("source"), extra["report_ts_nominal"])


def split_geo_groups(nowcast_configs: list[dict]) -> list[dict]:
    """Return one config per geo group of each config in *nowcast_configs*, with that group as ``geo_type``."""
    return [
        {**{key: value for key, value in nowcast_config.items() if key != "geo_groups"}, "geo_type": geo_group}
        for nowcast_config in nowcast_configs
        for geo_group in nowcast_config["geo_groups"]
    ]


def config_key(nowcast_config: dict) -> str:
    """Return a short ID of one geo group of a config (an item of ``split_geo_groups``).

    The model, signal, and geo group are readable; the params go into a hash,
    because one model and signal can run with more than one set of params.
    """
    params_hash = hashlib.sha256(json.dumps(nowcast_config["params"], sort_keys=True).encode()).hexdigest()[:8]
    return "__".join(
        [nowcast_config["model"], nowcast_config["signal"], "+".join(nowcast_config["geo_type"]), params_hash]
    )


def select_configs(split_configs: list[dict], config_keys: list[str] | None) -> list[dict]:
    """Return the items of *split_configs* whose ``config_key`` is in *config_keys*, or all of them if it is None.

    Keys without a config (the configs changed after the backfill emitted the event) are logged and ignored.
    """
    if config_keys is None:
        return split_configs
    selected = [nowcast_config for nowcast_config in split_configs if config_key(nowcast_config) in config_keys]
    unknown = set(config_keys) - {config_key(nowcast_config) for nowcast_config in selected}
    if unknown:
        logger.warning("Event names configs that this DAG does not have; ignoring them: %s", sorted(unknown))
    return selected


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
    fill_methods: list[str] | None = None,
) -> DAG:
    """Return a ``{pipeline_id}_nowcast`` DAG object.

    Triggered by *versioned_asset* events; runs each config in *nowcast_configs*
    via the nowcast R image on Docker (local) or Kubernetes (non-local).
    Each config runs one container per list of geo types in its ``geo_groups``,
    so a large geo type can get its own pod and pod resources.
    An event with a ``configs`` list (from the nowcast backfill) runs only the
    geo groups of configs with those ``config_key`` values.
    *fill_methods* limits the imported rows to these ``fill_method`` values; set it
    when a geo has more than one fill method (see ``run_nowcast_container``).

    After the runs, ``sync_recommendations`` writes the configs with a ``recommended``
    key to ``nowcast_registry.recommended_artifacts`` (see ``recommendations.py``).
    It also runs when runs fail; ``nowcasts_succeeded`` then fails the DAG run.

    Assign the return value to a module-level variable so Airflow's file
    scanner can discover it.
    """
    from dags.common.pipeline.nowcast.recommendations import validate_recommendations

    validate_recommendations(nowcast_configs)
    tags = [GLOBAL_CONST.TAG_ASSET_CONSUMER, pipeline_id] + (extra_tags or [])
    versioned_schema = f"{pipeline_id}_versioned"
    split_configs = split_geo_groups(nowcast_configs)

    _dag_id = f"{pipeline_id}_{dag_id_suffix}_nowcast" if dag_id_suffix else f"{pipeline_id}_nowcast"
    with DAG(
        dag_id=_dag_id,
        schedule=[versioned_asset],
        start_date=datetime(2020, 2, 1),
        catchup=False,
        tags=tags,
        max_active_runs=1000,
    ) as dag_obj:

        @task(inlets=[versioned_asset])
        def resolve_config(**context) -> list[dict]:
            """Return the ``run_nowcast`` kwargs of each geo group to run for the latest event."""
            from airflow.exceptions import AirflowSkipException

            from dags.common.pipeline.utils.helper_functions import print_asset_metadata

            triggering_asset_events = context["triggering_asset_events"]
            print_asset_metadata(triggering_asset_events, versioned_asset)
            event_extras = [event.extra for event in triggering_asset_events[versioned_asset]]
            if not event_extras:
                raise ValueError(
                    f"There are no events for this asset, {versioned_asset}. "
                    "Run the dag that generates this asset or manually add one."
                )

            asset_metadata = latest_event_for_source(event_extras, source)
            if asset_metadata is None:
                raise AirflowSkipException(f"no asset events for configured source '{source}' — skipping")

            return [
                {"nowcast_config": nowcast_config, "report_ts_nominal": asset_metadata["report_ts_nominal"]}
                for nowcast_config in select_configs(split_configs, asset_metadata.get("configs"))
            ]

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

        # The pool size times the pod CPU is the namespace CPU quota, so pods that stay after their
        # task stops can block new pods. A retry waits outside the pool slot until those pods stop.
        @task(
            pool="nowcast_containers",
            retries=3,
            retry_delay=timedelta(minutes=5),
            retry_exponential_backoff=True,
            # An R process that crashes in its signal handler can hang and keep the pod running.
            # The timeout stops the task, and on_kill deletes the pod.
            execution_timeout=timedelta(minutes=15),
            map_index_template=(
                "{{ nowcast_config['model'] }}__{{ nowcast_config['signal'] }}"
                "__{{ nowcast_config['geo_type'] | join('+') }}"
            ),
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
                fill_methods=fill_methods,
            )

        # all_done: run_nowcast.R registers the artifact before the fit, so a failed fit still has its registry row.
        @task(trigger_rule="all_done")
        def sync_recommendations():
            from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi
            from dags.common.pipeline.nowcast import recommendations

            hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
            recommendations.sync_recommendations(
                hook, source or pipeline_id, nowcast_configs, preferred_dow, training_exclusions
            )

        # Leaf with all_success: sync_recommendations succeeds after failed runs, so the run state needs this task.
        @task
        def nowcasts_succeeded():
            pass

        # Teardown: it also frees the backfill slot when the run fails, and the run state ignores it.
        @teardown
        def dequeue_backfill_events(**context):
            from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi

            event_extras = [event.extra for event in context["triggering_asset_events"][versioned_asset]]
            hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
            dequeue_events(hook, pipeline_id, event_extras, source)

        config = resolve_config()
        registry_ready = init_nowcast_registry()
        expanded = run_nowcast.expand_kwargs(config)
        config >> registry_ready >> expanded >> dequeue_backfill_events().as_teardown(setups=config)
        expanded >> sync_recommendations()
        expanded >> nowcasts_succeeded()

    return dag_obj
