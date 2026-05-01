"Each run represents a backfill of the claims files in the *FTP* folder."

import logging
import time
from datetime import datetime

import pendulum
from airflow.sdk import Asset, Metadata, Param, dag, task

import dags.common.utils.constants as GLOBAL_CONST
import dags.delphi_claims.utils.constants as CONST
from dags.delphi_claims.utils.claims_tasks import get_relevant_file_dicts


@dag(
    dag_id=f"{CONST.PIPELINE_ID}_backfill_asset",
    schedule=None,
    start_date=datetime(2024, 4, 17),
    catchup=False,
    tags=[
        GLOBAL_CONST.TAG_REAL_INDICATOR,
        CONST.PIPELINE_ID,
        GLOBAL_CONST.TAG_BACKFILL,
        GLOBAL_CONST.TAG_ASSET_GENERATOR,
    ],
    max_active_runs=1,
    params=GLOBAL_CONST.VERSIONING_DAG_RUN_PARAMS
    | GLOBAL_CONST.SKIP_ACQ_PARAM
    | {
        "start_date": Param(
            type="string", format="date", description="inclusive (any data released on this day is included)."
        ),
        "end_date": Param(type="string", format="date", description="exclusive (data strictly before this date)."),
        "load_all_files": Param(
            True,
            type="boolean",
            description="True if we should add every file associated with each logical date. If False then only load the latest file.",
        ),
        "source_filter": Param(
            default="both",
            type="string",
            enum=["both", "inpatient_adm", "outpatient_ov"],
            description="Only include files matching this source type. 'both' means include both inpatient and outpatient files.",
        ),
        "patching": Param(True, type="boolean"),
        "delay_assets": Param(
            60 * 60,
            type="integer",
            description="Seconds to sleep between asset events to avoid downstream DAG overwhelm. Default tuned to average ~1 hr per legacy Acquisition run.",
        ),
    },
)
def backfill_dag():
    claims_asset = Asset(CONST.ASSET_NAME)

    @task
    def data_date_range(**context):
        logger = logging.getLogger("airflow.task")
        logger.info(context["params"])

        start_date = pendulum.from_format(context["params"]["start_date"], "YYYY-MM-DD")
        end_date = pendulum.from_format(context["params"]["end_date"], "YYYY-MM-DD")
        return (start_date, end_date)

    @task(
        outlets=[claims_asset],
        map_index_template="{{ file_dict['source_timestamp_key'] }}",
        max_active_tis_per_dag=1,
    )
    def create_asset_events(file_dict, **context):
        file_dict["backfill"] = True
        file_dict["skip_acquisition"] = context["params"].get("skip_acquisition")
        file_dict["report_date"] = context["ds_nodash"]
        # The first asset doesn't need to sleep.
        if context["ti"].map_index != 0:
            # Throttle to avoid overwhelming legacy Acquisition.
            # Also, Airflow will group asset events if they happen too quickly,
            # so this helps avoid that:
            # https://github.com/apache/airflow/issues/56750
            time.sleep(context["params"].get("delay_assets", 1))

        yield Metadata(asset=claims_asset, extra=file_dict)

    dates = data_date_range()
    file_dicts = get_relevant_file_dicts(dates)
    # Due to luck, the Assets will be generated in the order of the input list,
    # but Airflow doesn't guarantee this. It might change in the future. I don't
    # know a way to future proof this. We'll just have to hope that doesn't
    # happen.
    create_asset_events.expand(file_dict=file_dicts)


backfill_dag()
