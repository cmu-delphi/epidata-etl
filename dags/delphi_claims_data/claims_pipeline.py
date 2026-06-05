"""Hospital-admissions and Doctors-visits  ingestion."""

import pendulum
from airflow.sdk import dag, task

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_claims_data.utils.constants as CONST
from dags.common.pipeline.operators.acq_operator import AcquisitionOperator
from dags.common.pipeline.utils.crosswalk import resolve_crosswalk_table_task
from dags.common.pipeline.utils.helper_functions import (
    drop_temp_tables_by_pattern,
    get_asset_metadata,
    make_create_schema_task,
    print_asset_metadata,
    resolve_config_bundle,
)
from dags.delphi_claims_data.utils.claims_task_groups import (
    get_versioning_group,
    load_ftp_data_into_postgres,
    process_county_or_hrr,
    process_other_geo,
)
from dags.delphi_claims_data.utils.claims_tasks import create_long_table


@dag(
    # preserving dag_id name to keep history together
    dag_id=CONST.PIPELINE_ID,
    schedule=CONST.ASSET,
    start_date=pendulum.datetime(2017, 8, 15, tz="America/New_York"),
    catchup=False,
    tags=[GLOBAL_CONST.TAG_REAL_INDICATOR, CONST.PIPELINE_ID, GLOBAL_CONST.TAG_ASSET_CONSUMER],
    template_searchpath=CONST.SEARCHPATH,
    user_defined_macros={"zip": zip},
)
def claims_data():
    @task(inlets=[CONST.ASSET], multiple_outputs=True)
    def resolve_pipeline_config(**context):
        """Extract all metadata from the asset event."""
        triggering_asset_events = context["triggering_asset_events"]
        print_asset_metadata(triggering_asset_events, CONST.ASSET)
        asset_metadata = get_asset_metadata(triggering_asset_events, CONST.ASSET)

        overwrite_flag = asset_metadata.get("overwrite_flag", False) or CONST.RUNTIME_ENVIRONMENT in [
            "local",
            "development",
        ]

        versioning_config = resolve_config_bundle(
            GLOBAL_CONST.VERSIONING_CONFIG, triggering_asset_events, CONST.ASSET, context
        )
        return {
            **{k: v for k, v in asset_metadata.items() if k not in versioning_config},
            "overwrite_flag": overwrite_flag,
            "versioning_config": versioning_config,
        }

    config = resolve_pipeline_config()
    create_schemas = make_create_schema_task(CONST.PIPELINE_ID)
    load_raw_data = load_ftp_data_into_postgres(
        config["source_timestamp_key"], config["filenames"], config["overwrite_flag"]
    )
    county_group = process_county_or_hrr.override(group_id="process_county")(
        "county", "patcountyfips", config["source_timestamp_key"], config["source"], config["report_date"]
    )
    hrr_group = process_county_or_hrr.override(group_id="process_hrr")(
        "hrr", "pathrrid", config["source_timestamp_key"], config["source"], config["report_date"]
    )
    long_table = create_long_table(
        source_timestamp_key=config["source_timestamp_key"], overwrite=config["overwrite_flag"]
    )

    config >> create_schemas >> [load_raw_data, long_table]

    # always make sure we load the data (if it's not already there) before creating the normalized tables
    load_raw_data >> [county_group["before"], hrr_group["before"]]
    long_table >> [county_group["after"], hrr_group["after"]]

    # these happen after, but we need to add the task dependency in the loop
    acquisition_task = AcquisitionOperator(
        postgres_conn_id=GLOBAL_CONST.PG_CONN_ID,
        ssh_conn_id=GLOBAL_CONST.ACQUISITION_CONN_ID,
        cronicle_conn_id=GLOBAL_CONST.CRONICLE_CONN_ID,
        load_table=f"{CONST.PIPELINE_ID}.{long_table}",
        issue_date=config["report_date"],
        source="health_system_partners",
        skip_flag=config["skip_acquisition"],
    )
    versioning_group = get_versioning_group(
        long_table,
        config["source_timestamp_key"],
        config["report_date"],
        config["source"],
        config["versioning_config"],
    )

    county_group["after"] >> acquisition_task
    hrr_group["after"] >> acquisition_task
    county_group["after"] >> versioning_group["before"]
    hrr_group["after"] >> versioning_group["before"]
    # now that we have them at county/hrr resolution, we need to geomap.
    crosswalk_table_name = resolve_crosswalk_table_task(version_id=CONST.CROSSWALK_VERSION)
    for geo_level in CONST.OTHER_GEOS:
        geomap_group = process_other_geo.override(group_id=f"process_{geo_level}")(
            geo_level, config["source_timestamp_key"], config["source"], crosswalk_table_name
        )
        county_group["normalized"] >> geomap_group["before"]
        long_table >> geomap_group["after"]
        geomap_group["after"] >> acquisition_task
        geomap_group["after"] >> versioning_group["before"]

    cleanup = drop_temp_tables_by_pattern(
        CONST.PIPELINE_ID, GLOBAL_CONST.PG_CONN_ID, config["drop_temp_tables"], config["source_timestamp_key"]
    )
    versioning_group["after"] >> cleanup
    acquisition_task >> cleanup


claims_data()

if __name__ == "__main__":
    claims_data().test()
