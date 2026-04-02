"""Hospital-admissions and Doctors-visits ingestion."""

import pendulum
from airflow.sdk import Asset, dag, task

import dags.common.utils.constants as GLOBAL_CONST
import dags.delphi_claims.utils.constants as CONST
from dags.common.utils.helper_functions import get_asset_metadata_value
from dags.delphi_claims.utils.claims_task_groups import (
    get_acquisition_group,
    get_versioning_group,
    load_ftp_data_into_postgres,
    process_county_or_hrr,
    process_other_geo,
)
from dags.delphi_claims.utils.claims_tasks import create_long_table, get_table_postfix


@dag(
    # preserving dag_id name to keep history together
    dag_id=CONST.PIPELINE_ID,
    schedule=Asset(CONST.ASSET_NAME),
    start_date=pendulum.datetime(2017, 8, 15, tz="America/New_York"),
    catchup=False,
    tags=[GLOBAL_CONST.TAG_REAL_INDICATOR, CONST.PIPELINE_ID, GLOBAL_CONST.TAG_ASSET_CONSUMER],
    template_searchpath=CONST.SEARCHPATH,
    user_defined_macros={"zip": zip},
)
def claims_data():
    claims_asset = Asset(CONST.ASSET_NAME)

    @task(inlets=[claims_asset])
    def get_overwrite_flag(triggering_asset_events):
        return get_asset_metadata_value(
            triggering_asset_events, claims_asset, "backfill", default=False
        ) or CONST.RUNTIME_ENVIRONMENT in ["local", "development"]

    table_postfix = get_table_postfix()
    overwrite_flag = get_overwrite_flag()
    loading_group = load_ftp_data_into_postgres(table_postfix)

    county_group = process_county_or_hrr.override(group_id="process_county")("county", "patcountyfips", table_postfix)
    hrr_group = process_county_or_hrr.override(group_id="process_hrr")("hrr", "pathrrid", table_postfix)

    # always make sure we load the data (if it's not already there) before creating the normalized tables
    loading_group["after"] >> county_group["before"]
    loading_group["after"] >> hrr_group["before"]

    long_table = create_long_table(table_postfix=table_postfix, overwrite=overwrite_flag)
    long_table >> county_group["after"]
    long_table >> hrr_group["after"]

    # these happen after, but we need to add the task dependency in the loop
    acquisition_group = get_acquisition_group(long_table)
    versioning_group = get_versioning_group(long_table, table_postfix)

    county_group["after"] >> acquisition_group["before"]
    hrr_group["after"] >> acquisition_group["before"]
    county_group["after"] >> versioning_group["before"]
    hrr_group["after"] >> versioning_group["before"]
    # now that we have them at county/hrr resolution, we need to geomap.
    for geo_level in CONST.OTHER_GEOS:
        geomap_group = process_other_geo.override(group_id=f"process_{geo_level}")(geo_level, table_postfix)
        county_group["normalized"] >> geomap_group["before"]
        long_table >> geomap_group["after"]
        geomap_group["after"] >> acquisition_group["before"]
        geomap_group["after"] >> versioning_group["before"]


claims_data()

if __name__ == "__main__":
    claims_data().test()
