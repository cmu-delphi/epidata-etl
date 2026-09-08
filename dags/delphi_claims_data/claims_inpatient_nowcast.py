"""Nowcasting pipeline for claims inpatient_adm signals."""

from airflow.sdk import DAG  # noqa: F401 — required for Airflow DAG file discovery

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_claims_data.utils.constants as CONST
from dags.common.pipeline.nowcast.dag import make_nowcast_dag

# ref_lag=182 + training_days=189 → need ~371 days of reporting triangle;
# use 280 days (40 weeks) as the versioned-data lookback window.
_CLAIMS_LOOKBACK_DAYS = 280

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
