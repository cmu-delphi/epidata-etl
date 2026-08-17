"""Hospital-admissions and Doctors-visits  ingestion."""

import pendulum
from airflow.sdk import dag, task

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_claims_data.utils.constants as CONST
from dags.common.pipeline.operators.acq_operator import AcquisitionOperator
from dags.common.pipeline.task_groups.versioning import make_versioning_tasks
from dags.common.pipeline.utils.crosswalk import resolve_crosswalk_table_task
from dags.common.pipeline.utils.helper_functions import (
    drop_temp_tables_by_pattern,
    get_asset_metadata,
    make_create_schema_task,
    print_asset_metadata,
    resolve_config_bundle,
)
from dags.delphi_claims_data.utils.claims_tasks import (
    calc_seven_day_sum,
    censor_ratio_and_insert,
    create_long_table,
    geomap_other_geos,
    load_ftp_data_into_postgres,
    normalize_claims,
    shrink_melted_table,
)


@dag(
    # preserving dag_id name to keep history together
    dag_id=CONST.PIPELINE_ID,
    schedule=CONST.ASSET,
    start_date=pendulum.datetime(2017, 8, 15, tz="America/New_York"),
    catchup=False,
    tags=[GLOBAL_CONST.TAG_REAL_INDICATOR, CONST.PIPELINE_ID, GLOBAL_CONST.TAG_ASSET_CONSUMER],
    template_searchpath=CONST.SEARCHPATH,
)
def claims_data():
    @task(inlets=[CONST.ASSET], multiple_outputs=True)
    def resolve_pipeline_config(**context):
        """Extract all metadata from the asset event and compute derived table names."""
        triggering_asset_events = context["triggering_asset_events"]
        print_asset_metadata(triggering_asset_events, CONST.ASSET)
        asset_metadata = get_asset_metadata(triggering_asset_events, CONST.ASSET)

        # Fail fast: `source` names the versioned table this run's rows land in.
        source = asset_metadata.get("source")
        if source not in ("inpatient_adm", "outpatient_ov"):
            raise ValueError(f"Unknown source: '{source}'. Expected 'inpatient_adm' or 'outpatient_ov'")

        key = asset_metadata["source_timestamp_key"]

        versioning_config = resolve_config_bundle(
            GLOBAL_CONST.VERSIONING_CONFIG, triggering_asset_events, CONST.ASSET, context
        )
        # ensure_dag_params writes an explicit null for any DAG param missing from
        # the asset run's param snapshot, and resolve_config_bundle only falls back
        # to its default when the key is ABSENT -- so a present-but-null arrives
        # here as None. Happens whenever an asset run predates a param being added
        # (e.g. a run that straddles a deploy). Coalesce to claims' default (-1 =
        # full history, from DEFAULT_VERSIONING_CONFIG_BUNDLE).
        if versioning_config.get("time_window_days") is None:
            versioning_config["time_window_days"] = -1
        versioning_config["emit_versioned_asset"] = source == "outpatient_ov"
        return {
            **{k: v for k, v in asset_metadata.items() if k not in versioning_config},
            # Surfaced top-level on purpose: `config` is a multiple_outputs XComArg,
            # and XComArg.__getitem__ REPLACES the key instead of nesting, so
            # config["versioning_config"]["time_window_days"] silently resolves to
            # a top-level XCom named "time_window_days".
            "time_window_days": versioning_config["time_window_days"],
            "raw_table_name": f"raw_{key}",
            "normalized_table_name": f"normalized_{key}",
            "melted_table_name": f"melted_{key}",
            "smoothed_table_name": f"smoothed_{key}",
            "pivoted_table_name": f"pivoted_{key}",
            "long_table_name": f"long_{key}",
            "versioning_config": versioning_config,
        }

    config = resolve_pipeline_config()
    create_schemas = make_create_schema_task(CONST.PIPELINE_ID)
    long_table = create_long_table(long_table_name=config["long_table_name"])
    load_raw_data = load_ftp_data_into_postgres(config["raw_table_name"], config["filenames"])
    normalize = normalize_claims(
        raw_table_name=config["raw_table_name"],
        normalized_table_name=config["normalized_table_name"],
        melted_table_name=config["melted_table_name"],
        report_date=config["report_date"],
    )
    shrink = shrink_melted_table(
        melted_table_name=config["melted_table_name"],
        report_date=config["report_date"],
        time_window_days=config["time_window_days"],
    )
    crosswalk_table_name = resolve_crosswalk_table_task(version_id=CONST.CROSSWALK_VERSION)
    geomap = geomap_other_geos(
        melted_table_name=config["melted_table_name"],
        source_timestamp_key=config["source_timestamp_key"],
        crosswalk_table_name=crosswalk_table_name,
    )
    smooth = calc_seven_day_sum(
        melted_table_name=config["melted_table_name"],
        pivoted_table_name=config["pivoted_table_name"],
        smoothed_table_name=config["smoothed_table_name"],
    )
    censor_insert = censor_ratio_and_insert(
        smoothed_table_name=config["smoothed_table_name"],
        long_table_name=config["long_table_name"],
        indicator_source=config["source"],
    )

    acquisition_task = AcquisitionOperator(
        postgres_conn_id=GLOBAL_CONST.PG_CONN_ID,
        ssh_conn_id=GLOBAL_CONST.ACQUISITION_CONN_ID,
        cronicle_conn_id=GLOBAL_CONST.CRONICLE_CONN_ID,
        load_table=f"{CONST.PIPELINE_ID}.{config['long_table_name']}",
        issue_date=config["report_date"],
        source="health_system_partners",
        skip_flag=config["skip_acquisition"],
    )

    # One parameterized versioning group: `source` (inpatient_adm or
    # outpatient_ov) resolves at runtime to pick the versioned table.
    versioning_group = make_versioning_tasks(
        GLOBAL_CONST.PG_CONN_ID,
        CONST.PIPELINE_ID,
        schema=CONST.VERSIONING_SCHEMA,
        source_table_name=config["long_table_name"],
        report_ts_nominal=config["report_date"],
        raw_file_name=config["source_timestamp_key"],
        version_table_name=config["source"],
        versioning_config=config["versioning_config"],
        versioned_asset=CONST.VERSIONED_ASSET,
    )

    cleanup = drop_temp_tables_by_pattern(
        CONST.PIPELINE_ID, GLOBAL_CONST.PG_CONN_ID, config["drop_temp_tables"], config["source_timestamp_key"]
    )

    (
        config
        >> create_schemas
        >> long_table
        >> load_raw_data
        >> normalize
        >> shrink
        >> geomap
        >> smooth
        >> censor_insert
        >> [acquisition_task, versioning_group["before"]]
    )
    crosswalk_table_name >> geomap
    versioning_group["after"] >> cleanup
    acquisition_task >> cleanup


claims_data()

if __name__ == "__main__":
    claims_data().test()
