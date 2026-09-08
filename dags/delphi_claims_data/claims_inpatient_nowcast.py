"""Nowcasting pipeline for claims inpatient_adm signals."""

from airflow.sdk import DAG  # noqa: F401 — required for Airflow DAG file discovery

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_claims_data.utils.constants as CONST
from dags.common.pipeline.nowcast.dag import make_nowcast_dag
from dags.common.pipeline.nowcast.evaluation_dag import make_nowcast_evaluation_dag
from dags.delphi_claims_data.utils.nowcast_inpatient_eval_configs import (
    EVAL_CONFIGS,
)
from dags.delphi_claims_data.utils.nowcast_inpatient_eval_configs import (
    EXCLUDE_GEOS as _CLAIMS_EXCLUDE_GEOS,
)

_DATE_QUERY = """
    SELECT MIN(report_ts_nominal_start)
    FROM claims_data_versioned.inpatient_adm
    WHERE report_ts_nominal_start BETWEEN %s AND %s
      AND EXTRACT(DOW FROM report_ts_nominal_start) = 3
    GROUP BY report_ts_nominal_start::date
    ORDER BY MIN(report_ts_nominal_start)
"""

# ref_lag=182 + training_days=189 → need ~371 days of reporting triangle;
# use 280 days (40 weeks) as the versioned-data lookback window.
_CLAIMS_LOOKBACK_DAYS = 280

_CLAIMS_GEO_TYPES = ["nation", "state"]

claims_data_inpatient_nowcast = make_nowcast_dag(
    CONST.PIPELINE_ID,
    CONST.VERSIONED_ASSET,
    CONST.INPATIENT_NOWCAST_CONFIGS,
    versioned_table="inpatient_adm",
    preferred_dow="Wed",
    lookback_days=_CLAIMS_LOOKBACK_DAYS,
    extra_tags=[GLOBAL_CONST.TAG_NOWCAST],
    dag_id_suffix="inpatient",
    source="inpatient_adm",
)

claims_data_inpatient_nowcast_evaluation = make_nowcast_evaluation_dag(
    CONST.PIPELINE_ID,
    EVAL_CONFIGS,
    _DATE_QUERY,
    notebook_path="include/nowcasting/evaluation_notebook.md",
    versioned_table="inpatient_adm",
    preferred_dow="Wed",
    lookback_days=_CLAIMS_LOOKBACK_DAYS,
    snap_to_dow=False,
    score_fill_forward=False,
    geo_types=_CLAIMS_GEO_TYPES,
    exclude_geos=_CLAIMS_EXCLUDE_GEOS,
    extra_tags=[GLOBAL_CONST.TAG_NOWCAST],
    eval_dag_name=f"{CONST.PIPELINE_ID}_inpatient_nowcast_evaluation",
    source="inpatient_adm",
)
