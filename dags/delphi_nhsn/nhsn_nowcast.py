"""Nowcasting pipeline for NHSN signals."""

from airflow.sdk import DAG  # noqa: F401 — required for Airflow DAG file discovery

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_nhsn.utils.constants as CONST
from dags.common.pipeline.nowcast.dag import make_nowcast_dag
from dags.common.pipeline.nowcast.evaluation_dag import make_nowcast_evaluation_dag
from dags.common.pipeline.versioned_asset_backfill_dag import make_versioned_asset_backfill_dag
from dags.delphi_nhsn.utils.nowcast_eval_configs import COVERAGE_HORIZONS, EVAL_CONFIGS, MAX_DATA_LATENCY_WEEKS
from dags.delphi_nhsn.utils.nowcast_eval_configs import EXCLUDE_GEOS as _NHSN_EXCLUDE_GEOS

_DATE_QUERY = """
    SELECT DISTINCT report_ts_nominal_start::date AS report_date
    FROM nhsn_versioned.metadata_main_all_versions
    WHERE report_ts_nominal_start::date BETWEEN %s AND %s
    ORDER BY report_date
"""

_NHSN_LOOKBACK_DAYS = 70  # 10 weeks

nhsn_nowcast = make_nowcast_dag(
    CONST.PIPELINE_ID,
    CONST.VERSIONED_ASSET,
    CONST.NOWCAST_CONFIGS,
    versioned_table="main",
    preferred_dow="Wed",
    lookback_days=_NHSN_LOOKBACK_DAYS,
    training_exclusions=CONST.TRAINING_EXCLUSIONS,
    extra_tags=[GLOBAL_CONST.TAG_NOWCAST],
)

nhsn_nowcast_backfill = make_versioned_asset_backfill_dag(
    CONST.PIPELINE_ID,
    CONST.VERSIONED_ASSET,
    _DATE_QUERY,
    {CONST.PIPELINE_ID: CONST.NOWCAST_CONFIGS},
    preferred_dow="Wed",
    training_exclusions=CONST.TRAINING_EXCLUSIONS,
    extra_tags=[GLOBAL_CONST.TAG_NOWCAST, GLOBAL_CONST.TAG_BACKFILL],
)

_NHSN_GEO_TYPES = ["census_division", "census_region", "hhs", "nation", "state"]


nhsn_nowcast_evaluation = make_nowcast_evaluation_dag(
    CONST.PIPELINE_ID,
    EVAL_CONFIGS,
    _DATE_QUERY,
    notebook_path="include/nowcasting/evaluation_notebook.md",
    versioned_table="main",
    preferred_dow="Wed",
    lookback_days=_NHSN_LOOKBACK_DAYS,
    geo_types=_NHSN_GEO_TYPES,
    exclude_geos=_NHSN_EXCLUDE_GEOS,
    training_exclusions=CONST.TRAINING_EXCLUSIONS,
    extra_tags=[GLOBAL_CONST.TAG_NOWCAST],
    coverage_horizons=COVERAGE_HORIZONS,
    max_data_latency_weeks=MAX_DATA_LATENCY_WEEKS,
)

nhsn_nowcast_evaluation_sat = make_nowcast_evaluation_dag(
    CONST.PIPELINE_ID,
    EVAL_CONFIGS,
    _DATE_QUERY,
    notebook_path="include/nowcasting/evaluation_notebook.md",
    versioned_table="main",
    preferred_dow="Sat",
    lookback_days=_NHSN_LOOKBACK_DAYS,
    geo_types=_NHSN_GEO_TYPES,
    exclude_geos=_NHSN_EXCLUDE_GEOS,
    training_exclusions=CONST.TRAINING_EXCLUSIONS,
    extra_tags=[GLOBAL_CONST.TAG_NOWCAST],
    eval_dag_name="nhsn_nowcast_evaluation_sat",
    versioning_notes="",
    coverage_horizons=COVERAGE_HORIZONS,
    max_data_latency_weeks=MAX_DATA_LATENCY_WEEKS,
)
