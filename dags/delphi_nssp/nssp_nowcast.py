"""Nowcasting pipeline for NSSP signals."""

from airflow.sdk import DAG  # noqa: F401 — required for Airflow DAG file discovery

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_nssp.utils.constants as CONST
from dags.common.pipeline.nowcast.dag import make_nowcast_dag
from dags.common.pipeline.versioned_asset_backfill_dag import make_versioned_asset_backfill_dag

_DATE_QUERY = """
    SELECT DISTINCT report_ts_nominal_start::date AS report_date
    FROM nssp_versioned.metadata_main_all_versions
    WHERE report_ts_nominal_start::date BETWEEN %s AND %s
    ORDER BY report_date
"""

_NSSP_LOOKBACK_DAYS = 70  # 10 weeks

nssp_nowcast = make_nowcast_dag(
    CONST.PIPELINE_ID,
    CONST.VERSIONED_ASSET,
    CONST.NOWCAST_CONFIGS,
    versioned_table="main",
    preferred_dow="Wed",
    lookback_days=_NSSP_LOOKBACK_DAYS,
    training_exclusions=CONST.TRAINING_EXCLUSIONS,
    extra_tags=[GLOBAL_CONST.TAG_NOWCAST],
    fill_methods=CONST.NOWCAST_FILL_METHODS,
)

nssp_nowcast_backfill = make_versioned_asset_backfill_dag(
    CONST.PIPELINE_ID,
    CONST.VERSIONED_ASSET,
    _DATE_QUERY,
    {CONST.PIPELINE_ID: CONST.NOWCAST_CONFIGS},
    preferred_dow="Wed",
    training_exclusions=CONST.TRAINING_EXCLUSIONS,
    extra_tags=[GLOBAL_CONST.TAG_NOWCAST, GLOBAL_CONST.TAG_BACKFILL],
)
