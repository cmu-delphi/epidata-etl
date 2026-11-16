"""Nowcasting pipeline for NSSP signals."""

from airflow.sdk import DAG  # noqa: F401 — required for Airflow DAG file discovery

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_nssp.utils.constants as CONST
from dags.common.pipeline.nowcast.dag import make_nowcast_dag
from dags.common.pipeline.nowcast.evaluation_dag import make_nowcast_evaluation_dag
from dags.common.pipeline.versioned_asset_backfill_dag import make_versioned_asset_backfill_dag
from dags.delphi_nssp.utils.nowcast_eval_configs import (
    COVERAGE_HORIZONS,
    EVAL_CONFIGS,
    MAX_DATA_LATENCY_WEEKS,
    MAX_PREDICTION_VALUE,
)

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

nssp_nowcast_evaluation = make_nowcast_evaluation_dag(
    CONST.PIPELINE_ID,
    EVAL_CONFIGS,
    _DATE_QUERY,
    notebook_path="include/nowcasting/evaluation_notebook.md",
    versioned_table="main",
    preferred_dow="Wed",
    lookback_days=_NSSP_LOOKBACK_DAYS,
    geo_types=["census_division", "census_region", "hhs", "nation", "state"],
    extra_tags=[GLOBAL_CONST.TAG_NOWCAST],
    max_prediction_value=MAX_PREDICTION_VALUE,
    coverage_horizons=COVERAGE_HORIZONS,
    fill_methods=CONST.NOWCAST_FILL_METHODS,
    training_exclusions=CONST.TRAINING_EXCLUSIONS,
    max_data_latency_weeks=MAX_DATA_LATENCY_WEEKS,
)
