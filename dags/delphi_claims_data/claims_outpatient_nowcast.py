"""Nowcasting pipeline for claims outpatient_ov signals."""

from airflow.sdk import DAG  # noqa: F401 — required for Airflow DAG file discovery

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_claims_data.utils.constants as CONST
from dags.common.pipeline.nowcast.dag import make_nowcast_dag
from dags.common.pipeline.nowcast.evaluation_dag import make_nowcast_evaluation_dag
from dags.common.pipeline.versioned_asset_backfill_dag import make_versioned_asset_backfill_dag
from dags.delphi_claims_data.utils.nowcast_outpatient_eval_configs import (
    EVAL_CONFIGS,
)
from dags.delphi_claims_data.utils.nowcast_outpatient_eval_configs import (
    EXCLUDE_GEOS as _CLAIMS_EXCLUDE_GEOS,
)

_DATE_QUERY = """
    SELECT MIN(report_ts_nominal_start)
    FROM claims_data_versioned.outpatient_ov
    WHERE report_ts_nominal_start BETWEEN %s AND %s
      AND EXTRACT(DOW FROM report_ts_nominal_start) = 3
    GROUP BY report_ts_nominal_start::date
    ORDER BY MIN(report_ts_nominal_start)
"""

# ref_lag=182 + training_days=189 → need ~371 days of reporting triangle;
# use 280 days (40 weeks) as the versioned-data lookback window.
_CLAIMS_LOOKBACK_DAYS = 280

_CLAIMS_GEO_TYPES = ["nation", "state"]

claims_data_nowcast_backfill = make_versioned_asset_backfill_dag(
    CONST.PIPELINE_ID,
    CONST.VERSIONED_ASSET,
    _DATE_QUERY,
    extra_tags=[GLOBAL_CONST.TAG_NOWCAST, GLOBAL_CONST.TAG_BACKFILL],
)

claims_data_nowcast = make_nowcast_dag(
    CONST.PIPELINE_ID,
    CONST.VERSIONED_ASSET,
    CONST.NOWCAST_CONFIGS,
    versioned_table="outpatient_ov",
    preferred_dow="Wed",
    lookback_days=_CLAIMS_LOOKBACK_DAYS,
    extra_tags=[GLOBAL_CONST.TAG_NOWCAST],
    source="outpatient_ov",
)

claims_data_outpatient_nowcast_evaluation = make_nowcast_evaluation_dag(
    CONST.PIPELINE_ID,
    EVAL_CONFIGS,
    _DATE_QUERY,
    notebook_path="include/nowcasting/evaluation_notebook.md",
    versioned_table="outpatient_ov",
    preferred_dow="Wed",
    snap_to_dow=False,
    lookback_days=_CLAIMS_LOOKBACK_DAYS,
    geo_types=_CLAIMS_GEO_TYPES,
    exclude_geos=_CLAIMS_EXCLUDE_GEOS,
    extra_tags=[GLOBAL_CONST.TAG_NOWCAST],
    eval_dag_name=f"{CONST.PIPELINE_ID}_outpatient_nowcast_evaluation",
    source="outpatient_ov",
)
