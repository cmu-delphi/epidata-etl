"""Hospital-admissions and Doctors-visits ingestion."""

import pendulum
from airflow.sdk import Asset, dag, task

import dags.common.utils.constants as GLOBAL_CONST
import dags.delphi_claims.utils.constants as CONST
from dags.common.operators.acq_operator import AcquisitionOperator
from dags.common.utils.helper_functions import get_asset_metadata_value, print_asset_metadata
from dags.delphi_claims.utils.claims_task_groups import (
    get_versioning_group,
    load_ftp_data_into_postgres,
    process_county_or_hrr,
    process_other_geo,
)
from dags.delphi_claims.utils.claims_tasks import create_long_table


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

    @task(inlets=[claims_asset], multiple_outputs=True)
    def get_dag_data(**context):
        """Extract all metadata from the asset event."""
        triggering_asset_events = context["triggering_asset_events"]
        print_asset_metadata(triggering_asset_events, claims_asset)
        overwrite_flag = get_asset_metadata_value(
            triggering_asset_events, claims_asset, "backfill", default=False
        ) or CONST.RUNTIME_ENVIRONMENT in ["local", "development"]
        return {
            "source_timestamp_key": get_asset_metadata_value(
                triggering_asset_events, claims_asset, "source_timestamp_key"
            ),
            "overwrite_flag": overwrite_flag,
            "source": get_asset_metadata_value(triggering_asset_events, claims_asset, "source"),
            "report_date": get_asset_metadata_value(triggering_asset_events, claims_asset, "report_date"),
            "ingestion_date": get_asset_metadata_value(triggering_asset_events, claims_asset, "date"),
            "filenames": get_asset_metadata_value(triggering_asset_events, claims_asset, "filenames"),
            "skip_acq_flag": get_asset_metadata_value(
                triggering_asset_events, claims_asset, "skip_acquisition", default=False
            ),
        }

    dag_data = get_dag_data()
    load_raw_data = load_ftp_data_into_postgres(
        dag_data["source_timestamp_key"], dag_data["filenames"], dag_data["overwrite_flag"]
    )
    county_group = process_county_or_hrr.override(group_id="process_county")(
        "county", "patcountyfips", dag_data["source_timestamp_key"], dag_data["source"], dag_data["ingestion_date"]
    )
    hrr_group = process_county_or_hrr.override(group_id="process_hrr")(
        "hrr", "pathrrid", dag_data["source_timestamp_key"], dag_data["source"], dag_data["ingestion_date"]
    )
    long_table = create_long_table(
        source_timestamp_key=dag_data["source_timestamp_key"], overwrite=dag_data["overwrite_flag"]
    )

    dag_data >> [load_raw_data, long_table]
    # always make sure we load the data (if it's not already there) before creating the normalized tables
    load_raw_data >> [county_group["before"], hrr_group["before"]]
    long_table >> [county_group["after"], hrr_group["after"]]

    # these happen after, but we need to add the task dependency in the loop
    acquisition_task = AcquisitionOperator(
        postgres_conn_id=GLOBAL_CONST.PG_CONN_ID,
        ssh_conn_id=GLOBAL_CONST.ACQUISITION_CONN_ID,
        cronicle_conn_id=GLOBAL_CONST.CRONICLE_CONN_ID,
        load_table=f"{CONST.PIPELINE_ID}.{long_table}",
        issue_date=dag_data["report_date"],
        source="health_system_partners",
        skip_flag=dag_data["skip_acq_flag"],
    )
    versioning_group = get_versioning_group(
        long_table, dag_data["source_timestamp_key"], dag_data["source"], dag_data["ingestion_date"]
    )

    county_group["after"] >> acquisition_task
    hrr_group["after"] >> acquisition_task
    county_group["after"] >> versioning_group["before"]
    hrr_group["after"] >> versioning_group["before"]
    # now that we have them at county/hrr resolution, we need to geomap.
    for geo_level in CONST.OTHER_GEOS:
        geomap_group = process_other_geo.override(group_id=f"process_{geo_level}")(
            geo_level, dag_data["source_timestamp_key"], dag_data["source"]
        )
        county_group["normalized"] >> geomap_group["before"]
        long_table >> geomap_group["after"]
        geomap_group["after"] >> acquisition_task
        geomap_group["after"] >> versioning_group["before"]


claims_data()

if __name__ == "__main__":
    claims_data().test()
