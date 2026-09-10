"""Asset DAG for FluView data from CDC.

Polls CDC until the current issue passes the Airflow Variable
``fluview_last_issue``, downloads one zip per geo tier (nat, hhs, cen, sta),
stores each unchanged in S3 and emits one ``fluview/pull`` asset carrying the
four keys. Each zip holds three sheets. See ``README.md`` ("Asset DAG") for
the S3 layout and the terms used here.
"""

import os
from datetime import datetime

import pendulum
import requests
import structlog
from airflow.models import Variable
from airflow.sdk import Metadata, dag, task
from airflow.sdk.bases.sensor import PokeReturnValue

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_fluview.utils.constants as CONST
from dags.common.asset.utils.data_loading import fetch_fluview_metadata, load_fluview_zip_to_s3
from dags.common.core import http_retry

logger = structlog.get_logger("fluview_asset")

AWS_S3_BUCKET = os.getenv("AWS_S3_BUCKET", "localdev")
AWS_CONN_ID = GLOBAL_CONST.AWS_CONN_ID
PIPELINE_ID = "fluview"


@dag(
    dag_id="fluview_asset_ingestion",
    # FluView typically publishes new data on Fridays; poll from noon UTC onward.
    schedule="0 12 * * 5",
    start_date=datetime(2025, 3, 5),
    catchup=False,
    tags=[GLOBAL_CONST.TAG_ASSET_GENERATOR, "fluview"],
    max_active_runs=1,
)
def fluview_asset():
    @task.sensor(
        poke_interval=60 * 60,
        # CDC publishes weekly; a late release must not fail the run before the next cycle.
        timeout=7 * 24 * 60 * 60,
        mode="reschedule",
    )
    def check_if_fluview_updated() -> PokeReturnValue:
        """Poll CDC until the current issue is past the last downloaded one.

        Returns the metadata dict as the xcom value so downstream tasks need not
        re-fetch it. Stamps one ``pull_ts`` so every geo tier's zip shares a
        timestamp and date.
        """
        try:
            metadata = fetch_fluview_metadata()
        except requests.exceptions.RequestException as e:
            if http_retry.is_transient_http_error(e):
                logger.warning("Transient CDC FluView API error; treating as no update", error=str(e))
                return PokeReturnValue(is_done=False)
            raise
        metadata["pull_ts"] = pendulum.now("UTC").format(GLOBAL_CONST.TIMESTAMP_FORMAT)
        last_issue = int(Variable.get("fluview_last_issue", default_var=0))
        return PokeReturnValue(
            is_done=metadata["issue"] > last_issue,
            xcom_value=metadata,
        )

    @task(**http_retry.TASK_RETRY_ARGS)
    def upload_tier(tier: str, metadata: dict) -> str:
        """Download one geo tier's zip for the current and prior season and store it in S3 unchanged.

        Returns the S3 key.
        """
        timestamp = metadata["pull_ts"]
        date_str = timestamp[:8]
        season_ids = [metadata["season_id"] - 1, metadata["season_id"]]
        s3_key = f"{PIPELINE_ID}/{date_str}/{tier}_{timestamp}.zip"
        load_fluview_zip_to_s3(
            aws_conn_id=AWS_CONN_ID,
            tier_id=metadata["tier_ids"][tier],
            location_ids=metadata["location_ids"][tier],
            season_ids=season_ids,
            s3_bucket=AWS_S3_BUCKET,
            s3_key=s3_key,
        )
        return s3_key

    @task(outlets=[CONST.PULL_ASSET])
    def emit_pull_asset(s3_keys: list[str]):
        yield Metadata(CONST.PULL_ASSET, {"s3_keys": list(s3_keys)})

    @task
    def update_last_issue(metadata: dict):
        # Airflow 3's Variable.set requires a string value; issue is an int.
        Variable.set("fluview_last_issue", str(metadata["issue"]))

    metadata = check_if_fluview_updated()
    s3_keys = upload_tier.partial(metadata=metadata).expand(tier=list(CONST.GEO_TIERS))
    emit_pull_asset(s3_keys) >> update_last_issue(metadata)


fluview_asset()

if __name__ == "__main__":
    fluview_asset().test()
