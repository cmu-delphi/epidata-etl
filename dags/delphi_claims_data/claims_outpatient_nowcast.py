"""Nowcasting pipeline for claims outpatient_ov signals."""

from airflow.sdk import DAG  # noqa: F401 — required for Airflow DAG file discovery

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_claims_data.utils.constants as CONST
from dags.common.pipeline.nowcast.dag import make_nowcast_dag
from dags.common.pipeline.versioned_asset_backfill_dag import make_versioned_asset_backfill_dag

# Both claims tables are loaded from the same drop, so they have the same report dates.
# The query reads inpatient_adm because it is the smaller table.
_DATE_QUERY = """
    SELECT MIN(report_ts_nominal_start)
    FROM claims_data_versioned.inpatient_adm
    WHERE report_ts_nominal_start BETWEEN %s AND %s
      AND EXTRACT(DOW FROM report_ts_nominal_start) = 2
    GROUP BY report_ts_nominal_start::date
    ORDER BY MIN(report_ts_nominal_start)
"""

# ref_lag=182 + training_days=189 → need ~371 days of reporting triangle;
# use 280 days (40 weeks) as the versioned-data lookback window.
_CLAIMS_LOOKBACK_DAYS = 280

claims_data_nowcast_backfill = make_versioned_asset_backfill_dag(
    CONST.PIPELINE_ID,
    CONST.VERSIONED_ASSET,
    _DATE_QUERY,
    # Both claims nowcast DAGs consume this asset, so a date is missing if either lacks it.
    {"outpatient_ov": CONST.NOWCAST_CONFIGS, "inpatient_adm": CONST.INPATIENT_NOWCAST_CONFIGS},
    preferred_dow="Wed",
    extra_tags=[GLOBAL_CONST.TAG_NOWCAST, GLOBAL_CONST.TAG_BACKFILL],
)

claims_data_outpatient_nowcast = make_nowcast_dag(
    CONST.PIPELINE_ID,
    CONST.VERSIONED_ASSET,
    CONST.NOWCAST_CONFIGS,
    versioned_table="outpatient_ov",
    preferred_dow="Wed",
    lookback_days=_CLAIMS_LOOKBACK_DAYS,
    extra_tags=[GLOBAL_CONST.TAG_NOWCAST],
    dag_id_suffix="outpatient",
    source="outpatient_ov",
)
