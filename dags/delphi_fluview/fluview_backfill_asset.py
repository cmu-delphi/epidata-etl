"""Backfill asset DAG for FluView.

The archive this DAG replays comes from two sources, both uploaded under the
live ``fluview/`` S3 prefix: `tools/legacy_data/fluview_archive_to_raw.py`
copies the raw CDC zip archive for issues >= 201740, and
`tools/legacy_data/fluview_to_pseudo_raw.py` synthesizes ILINet-only zips
for older issues from the legacy epidata DB. Both write the same
``fluview/<YYYYMMDD>/<tier>[_<issue>]_<YYYYMMDDTHHMMSS>.zip`` layout the live
``fluview_asset_ingestion`` DAG uses, with the issue folded into the replay
filenames so pulls can be ordered and grouped unambiguously.

The pipeline (`fluview_pipeline.py`) is triggered once per pull, not once per
geo tier, so this DAG groups zips by ``(source_date, delphi_ts)`` and emits
one ``fluview/pull`` event per pull, carrying all four geo-tier keys -- the
same way `fluview_asset.py` does for live pulls.
"""

import logging
from datetime import datetime

import pendulum
from airflow.sdk import Metadata, dag, task

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_fluview.utils.constants as CONST
from dags.common.asset.utils.helper_functions import (
    apply_backfill_order_flags,
    ensure_dag_params,
    get_s3_all_files_metadata,
    throttle_asset_event,
)

DAG_PARAMS = (
    GLOBAL_CONST.VERSIONING_DAG_RUN_PARAMS | GLOBAL_CONST.DAG_CONTROL_PARAMS | GLOBAL_CONST.BACKFILL_DAG_RUN_PARAMS
)


@dag(
    dag_id=f"{CONST.PIPELINE_ID}_backfill_asset",
    schedule=None,
    start_date=datetime(2026, 9, 1),
    catchup=False,
    tags=[
        GLOBAL_CONST.TAG_REAL_INDICATOR,
        CONST.PIPELINE_ID,
        GLOBAL_CONST.TAG_BACKFILL,
        GLOBAL_CONST.TAG_ASSET_GENERATOR,
    ],
    params=DAG_PARAMS,
)
def fluview_backfill_asset():
    @task
    def get_files_list(**context):
        logger = logging.getLogger("fluview_backfill_asset.get_files_list")
        start_date = pendulum.from_format(context["params"]["start_date"], "YYYY-MM-DD")
        end_date = pendulum.from_format(context["params"]["end_date"], "YYYY-MM-DD")

        s3_files = get_s3_all_files_metadata(GLOBAL_CONST.AWS_CONN_ID, GLOBAL_CONST.AWS_S3_BUCKET, CONST.PIPELINE_ID)
        s3_files = [
            f for f in s3_files if start_date <= pendulum.from_format(f.source_date, "YYYYMMDD", tz="UTC") <= end_date
        ]
        s3_files = [f for f in s3_files if f.filename not in CONST.IGNORED_FILES]

        # Group every zip belonging to one CDC pull -- (source_date, delphi_ts) --
        # into a single entry, since the pipeline consumes all four geo tiers together.
        groups: dict[tuple, dict] = {}
        for f in s3_files:
            match = CONST.S3_KEY_METADATA_RE.match(f.metadata)
            if match is None:
                logger.warning(f"Skipping file with unrecognized metadata: filename={f.filename!r}")
                continue
            # The regex still tolerates a trailing _<issue> suffix on replay filenames
            # (unused here now); the asset payload no longer carries "issue" at all.
            tier, _issue_str = match.groups()
            key = (f.source_date, f.delphi_ts)
            entry = groups.setdefault(
                key,
                {"source_date": f.source_date, "delphi_ts": f.delphi_ts, "tiered_keys": []},
            )
            entry["tiered_keys"].append((tier, f.filename))

        result = []
        for entry in groups.values():
            tiered_keys = entry.pop("tiered_keys")
            if not tiered_keys:
                continue
            tiered_keys.sort(key=lambda tk: CONST.GEO_TIERS.index(tk[0]))
            entry["s3_keys"] = [filename for _tier, filename in tiered_keys]
            entry["filename"] = entry["s3_keys"][0]
            entry["delphi_ts"] = entry["delphi_ts"].isoformat()
            result.append(entry)

        if not context["params"]["load_all_files"]:
            latest_by_source_date = {}
            for entry in result:
                existing = latest_by_source_date.get(entry["source_date"])
                if existing is None or entry["delphi_ts"] > existing["delphi_ts"]:
                    latest_by_source_date[entry["source_date"]] = entry
            result = list(latest_by_source_date.values())

        result.sort(key=lambda e: (e["source_date"], e["delphi_ts"]))
        apply_backfill_order_flags(result, context)
        return result

    @task(
        outlets=[CONST.PULL_ASSET],
        map_index_template="{{ file_dict['filename'] }}",
        max_active_tis_per_dag=1,
    )
    def create_asset_events(file_dict, **context):
        file_dict["init_versioning_with_indices"] = False
        merged = ensure_dag_params(file_dict, DAG_PARAMS, context)
        throttle_asset_event(
            context,
            dag_id=CONST.PIPELINE_ID,
            sources=[sheet_spec["version_table_name"] for sheet_spec in CONST.SHEETS.values()],
            queue_key=merged["filename"],
            report_ts_nominal=pendulum.parse(file_dict["delphi_ts"]),
        )
        yield Metadata(CONST.PULL_ASSET, extra=merged)

    create_asset_events.expand(file_dict=get_files_list())


fluview_backfill_asset()

if __name__ == "__main__":
    fluview_backfill_asset().test()
