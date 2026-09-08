"""Backfill asset DAG for rvdss.

Bootstraps pre-June-2024 history from delphi-epidata's own production Epidata
API instead of re-scraping PHAC's pre-2024 weekly HTML report pages -- see
INDICATOR_ANALYSIS_SUMMARY.md for why (production's own RVDSS acquisition
appears to have stopped around 2024w34, and re-deriving a decade of
report-format changes from scratch is large, fragile effort production
already did once).

Fetches every (geo_type, geo_value, epiweek) row production has in the
requested date range, groups rows by their reported `issue` date, and emits
one asset event per issue group -- so backfilled rows get a real historical
`report_ts_nominal` (the date production itself last confirmed that value),
not "today" for everything, mirroring nrevss/nhsn's "one event per historical
snapshot" backfill shape. Each group's rows are reshaped back into
RVD_CurrentWeekTable.csv's raw column shape (see
rvdss_client.reconstruct_raw_row) so they flow through the exact same
normalize_table.sql as live-scraped data -- no second code path needed.

This does NOT reconstruct production's full revision history -- only each
key's most-recently-confirmed value as of the requested range, tagged with
the issue it was confirmed under (production's API only exposes the current
best-known issue per key unless every intermediate issue is requested
individually, which isn't practical at ~450 issues x 4 geo levels). See
INDICATOR_ANALYSIS_SUMMARY.md for the full tradeoffs.

`start_date`/`end_date` (both required, see `BACKFILL_DAG_RUN_PARAMS`) bound
which epiweeks to pull from production, e.g. "2015-01-01"/"2024-12-31" for
everything production has.
"""

from datetime import datetime

import pendulum
from airflow.sdk import Metadata, dag, task
from epiweeks import Week

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_rvdss.utils.constants as CONST
from dags.common.asset.utils.data_loading import load_dict_iterator_to_s3_csv_gz
from dags.common.asset.utils.helper_functions import (
    S3FileMetadata,
    apply_backfill_order_flags,
    ensure_dag_params,
    throttle_asset_event,
)
from dags.common.core import http_retry
from dags.delphi_rvdss.utils.rvdss_client import fetch_prod_history, group_rows_by_issue, iter_backfill_rows

DAG_PARAMS = (
    GLOBAL_CONST.VERSIONING_DAG_RUN_PARAMS | GLOBAL_CONST.DAG_CONTROL_PARAMS | GLOBAL_CONST.BACKFILL_DAG_RUN_PARAMS
)


def _epiweek_of(date_str: str) -> int:
    d = pendulum.from_format(date_str, "YYYY-MM-DD", tz="UTC").date()
    week = Week.fromdate(d, system="cdc")
    return week.year * 100 + week.week


@dag(
    dag_id=f"{CONST.PIPELINE_ID}_backfill_asset",
    schedule=None,
    start_date=datetime(2025, 4, 1),
    catchup=False,
    tags=[
        GLOBAL_CONST.TAG_REAL_INDICATOR,
        CONST.PIPELINE_ID,
        GLOBAL_CONST.TAG_BACKFILL,
        GLOBAL_CONST.TAG_ASSET_GENERATOR,
    ],
    params=DAG_PARAMS,
)
def rvdss_backfill_asset():
    @task(**http_retry.TASK_RETRY_ARGS)
    def get_issue_groups(**context):
        start_epiweek = _epiweek_of(context["params"]["start_date"])
        end_epiweek = _epiweek_of(context["params"]["end_date"])

        with http_retry.fail_fast_unless_transient("Failed to fetch RVDSS history from epidata"):
            rows = fetch_prod_history(start_epiweek, end_epiweek)
        groups = group_rows_by_issue(rows)

        result = []
        for issue, group_rows in groups.items():
            issue_date_str = str(issue)  # YYYYMMDD
            filename = f"{CONST.PIPELINE_ID}/{issue_date_str}/{CONST.RVDSS_PREFIX}_{issue_date_str}T000000.csv.gz"
            load_dict_iterator_to_s3_csv_gz(
                GLOBAL_CONST.AWS_CONN_ID,
                iter_backfill_rows(group_rows),
                key=filename,
                bucket=GLOBAL_CONST.AWS_S3_BUCKET,
            )
            result.append(S3FileMetadata.from_s3_filename(filename).__dict__)

        result.sort(key=lambda f: f["source_date"])
        apply_backfill_order_flags(result, context)
        return result

    @task(
        outlets=[CONST.ASSET],
        map_index_template="{{ file_dict['filename'] }}",
        max_active_tis_per_dag=1,
    )
    def create_asset_events(file_dict, **context):
        file_dict["init_versioning_with_indices"] = False
        merged_file = ensure_dag_params(file_dict, DAG_PARAMS, context)
        throttle_asset_event(
            context,
            dag_id=CONST.PIPELINE_ID,
            sources=["main"],
            queue_key=merged_file["filename"],
            report_ts_nominal=pendulum.from_format(merged_file["source_date"], "YYYYMMDD"),
        )
        yield Metadata(asset=CONST.ASSET, extra=merged_file)

    # Due to luck, the Assets will be generated in the order of the input list,
    # but Airflow doesn't guarantee this (see nrevss_backfill_asset.py's identical caveat).
    create_asset_events.expand(file_dict=get_issue_groups())


rvdss_backfill_asset()

if __name__ == "__main__":
    rvdss_backfill_asset().test()
