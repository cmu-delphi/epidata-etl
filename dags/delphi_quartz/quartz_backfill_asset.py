"""Backfill asset DAG for the Quartz Instrument antigen tests (covid + flu).

Enumerates every drop already sitting in one assay's stash bucket prefix
within a date range (e.g. historical drops that predate when live ingestion
started) and drives `quartz_{key}_asset_ingestion` (quartz_asset.py) once per
drop, in order -- NOT the "copy to lake + emit the asset directly" shape
nrevss/nhsn's backfills use. Every historical drop needs to go through the
same accumulate/re-aggregate-from-the-whole-pile path a live drop does (see
quartz_asset.py's module docstring for why); duplicating that logic here
instead of triggering the DAG that already has it would defeat the point of
the two-DAG split. See INDICATOR_ANALYSIS_SUMMARY.md.

One dag_id per assay (`make_quartz_backfill_asset`, looped over
`CONST.SOURCES` below), matching `quartz_asset.py`.

`start_date`/`end_date` (both required, see `BACKFILL_DAG_RUN_PARAMS`) bound
which stash drops get replayed.

Ordering: each drop is triggered one at a time (`max_active_tis_per_dag=1`)
and waited on to completion before the next starts -- the smoothed signal
reads back trailing history from the versioned table, so drops must land
chronologically for the 7-day pooling to mean anything. That guarantees
quartz_{key}_asset_ingestion runs, and finishes, in order; `get_drops_in_range`
also threads `queue_throttle_assets`/`max_concurrent_pipeline_runs` through
each drop's trigger conf so the downstream `quartz` pipeline DAG's own
versioning step (`wait_for_queue_ordering`) enforces the same FIFO order,
rather than firing asynchronously with no ordering guarantee.

IMPORTANT: unlike nrevss/claims (whose backfill DAGs never touch the live
ingestion DAG), this one drives `quartz_{key}_asset_ingestion` directly --
so it can't rely on the usual "pause the live ingestion DAG before running
its backfill" SOP other pipelines use. That SOP doesn't actually work here:
a paused DAG's triggered runs stay queued and never execute (Airflow's own
scheduler behavior, not specific to `TriggerDagRunOperator`), so pausing
`quartz_{key}_asset_ingestion` would just make this DAG hang waiting on runs
that can never start. Instead, `quartz_{key}_asset_ingestion` defaults
`queue_throttle_assets=True` for its own live runs too (see its module
docstring's `_QUEUE_ORDERING_OVERRIDE_PARAMS` note) -- so a live drop's
pipeline versioning step correctly waits behind any earlier-dated backfill
entry still in `run_queue`, without needing live ingestion paused at all.
No manual pause/unpause step is required before running this DAG.
"""

from datetime import datetime

import pendulum
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import dag, task

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_quartz.utils.constants as CONST
from dags.common.asset.utils.helper_functions import apply_backfill_order_flags
from dags.delphi_quartz.utils.quartz_stash_client import list_stash_drops, parse_drop_folder

DAG_PARAMS = (
    GLOBAL_CONST.VERSIONING_DAG_RUN_PARAMS | GLOBAL_CONST.DAG_CONTROL_PARAMS | GLOBAL_CONST.BACKFILL_DAG_RUN_PARAMS
)


def make_quartz_backfill_asset(source: CONST.QuartzSource):
    """Build one assay's backfill DAG. Called once per `CONST.SOURCES` entry, below."""

    @dag(
        dag_id=f"{CONST.PIPELINE_ID}_{source.key}_backfill_asset",
        schedule=None,
        start_date=datetime(2025, 4, 1),
        catchup=False,
        tags=[
            GLOBAL_CONST.TAG_REAL_INDICATOR,
            GLOBAL_CONST.TAG_UNDER_CONSTRUCTION,
            f"{CONST.PIPELINE_ID}_{source.key}",
            GLOBAL_CONST.TAG_BACKFILL,
            GLOBAL_CONST.TAG_ASSET_GENERATOR,
        ],
        params=DAG_PARAMS,
    )
    def quartz_backfill_asset():
        @task
        def get_drops_in_range(**context) -> list[dict]:
            """Every drop_folder in this assay's stash bucket within
            [start_date, end_date], chronological (list_stash_drops already
            sorts), each carrying the trigger conf quartz_{key}_asset_ingestion
            needs -- NOT copied to the lake here anymore; that DAG's own
            pull_from_stash does that when triggered below, exactly like a
            live drop.
            """
            start_date = pendulum.from_format(context["params"]["start_date"], "YYYY-MM-DD", tz="UTC")
            end_date = pendulum.from_format(context["params"]["end_date"], "YYYY-MM-DD", tz="UTC")

            stash_bucket = CONST.get_stash_bucket()
            drops = list_stash_drops(CONST.STASH_AWS_CONN_ID, stash_bucket, source.stash_prefix)
            drops = [d for d in drops if d not in CONST.IGNORED_FILES]
            in_range = [d for d in drops if start_date <= parse_drop_folder(d) <= end_date]

            result = [
                {"drop_folder": drop_folder, "userid": context["params"]["userid"]} for drop_folder in in_range
            ]
            # Sets build_metadata_tables/finalize_versioning_with_indices: False on
            # every entry but the group's last, True on the last -- same ordering
            # flags every other backfill in this repo sets, just landing here as
            # trigger conf instead of directly on an emitted asset event's metadata.
            apply_backfill_order_flags(result, context)
            for entry in result:
                entry["init_versioning_with_indices"] = False
                # queue_throttle_assets/max_concurrent_pipeline_runs need to
                # survive the same "one extra hop" into quartz_asset.py's own
                # params that init_versioning_with_indices above (and
                # apply_backfill_order_flags's flags) already do -- without
                # this, quartz_{key}_asset_ingestion's own DAG_CONTROL_PARAMS
                # default (queue_throttle_assets=False) silently wins over
                # this DAG's BACKFILL_DAG_RUN_PARAMS default (True), since
                # trigger conf only overrides params it explicitly sets. That
                # left every backfill run's versioning step without the FIFO
                # ordering protection backfill is supposed to get for free.
                entry["queue_throttle_assets"] = context["params"]["queue_throttle_assets"]
                entry["max_concurrent_pipeline_runs"] = context["params"]["max_concurrent_pipeline_runs"]
            return result

        # Due to luck (past the point this DAG's own control ends -- see module
        # docstring), the quartz pipeline DAG each of these asset-triggers will
        # tend to run in the order below, but Airflow doesn't guarantee it.
        # Order matters a lot here specifically, so at minimum this DAG itself
        # drives quartz_{key}_asset_ingestion one at a time, in order, each one
        # fully finished before the next starts.
        TriggerDagRunOperator.partial(
            task_id="trigger_asset_ingestion",
            trigger_dag_id=f"{CONST.PIPELINE_ID}_{source.key}_asset_ingestion",
            wait_for_completion=True,
            poke_interval=15,
            allowed_states=["success"],
            failed_states=["failed"],
            max_active_tis_per_dag=1,
            map_index_template="{{ conf['drop_folder'] }}",
        ).expand(conf=get_drops_in_range())

    return quartz_backfill_asset()


for _source in CONST.SOURCES:
    make_quartz_backfill_asset(_source)
