"""Nowcasting pipeline for NHSN signals."""

from airflow.sdk import DAG  # noqa: F401 — required for Airflow DAG file discovery

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_nhsn.utils.constants as CONST
from dags.common.pipeline.nowcast.dag import make_nowcast_dag
from dags.common.pipeline.nowcast.evaluation_dag import make_nowcast_evaluation_dag
from dags.common.pipeline.versioned_asset_backfill_dag import make_versioned_asset_backfill_dag
from dags.delphi_nhsn.utils.nowcast_eval_configs import EVAL_CONFIGS

_DATE_QUERY = """
    SELECT DISTINCT report_ts_nominal_start
    FROM nhsn_versioned.metadata_main_all_versions
    WHERE report_ts_nominal_start BETWEEN %s AND %s
    ORDER BY report_ts_nominal_start
"""

_NHSN_LOOKBACK_DAYS = 70  # 10 weeks

nhsn_nowcast = make_nowcast_dag(
    CONST.PIPELINE_ID,
    CONST.VERSIONED_ASSET,
    CONST.NOWCAST_CONFIGS,
    versioned_table="main",
    preferred_dow="Wed",
    lookback_days=_NHSN_LOOKBACK_DAYS,
    extra_tags=[GLOBAL_CONST.TAG_NOWCAST],
)

nhsn_nowcast_backfill = make_versioned_asset_backfill_dag(
    CONST.PIPELINE_ID,
    CONST.VERSIONED_ASSET,
    _DATE_QUERY,
    extra_tags=[GLOBAL_CONST.TAG_NOWCAST, GLOBAL_CONST.TAG_BACKFILL],
)

_NHSN_GEO_TYPES = ["census_division", "census_region", "hhs", "nation", "state"]

# US territories with intermittent NHSN reporting; excluded from evaluation to
# avoid spurious null-model scores from fill-value fallback.
_NHSN_EXCLUDE_GEOS = [
    ("state", "as"),  # American Samoa
    ("state", "gu"),  # Guam
    ("state", "mp"),  # Northern Mariana Islands
    ("state", "vi"),  # Virgin Islands
]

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
    extra_tags=[GLOBAL_CONST.TAG_NOWCAST],
)

nhsn_nowcast_evaluation = make_nowcast_evaluation_dag(
    CONST.PIPELINE_ID,
    EVAL_CONFIGS,
    _DATE_QUERY,
    notebook_path="include/nowcasting/evaluation_notebook.md",
    versioned_table="main",
    preferred_dow="Sat",
    lookback_days=_NHSN_LOOKBACK_DAYS,
    geo_types=_NHSN_GEO_TYPES,
    exclude_geos=_NHSN_EXCLUDE_GEOS,
    extra_tags=[GLOBAL_CONST.TAG_NOWCAST],
    eval_dag_name="nhsn_nowcast_evaluation_sat",
)
