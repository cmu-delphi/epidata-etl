"""Asset DAG for FluView (ILINet / WHO NREVSS) data from CDC.

Downloads one CDC zip per geo tier (nat, hhs, cen, sta) and stores each
unchanged in S3, then emits a single asset, `fluview/pull`, carrying the four
S3 keys. Each zip holds three sheets: ILINet outpatient ILI surveillance and
two respiratory lab sheets CDC calls WHO/NREVSS but asked us to publish under
the term "resp_lab" instead, since "NREVSS" names the surveillance system and
is used for many other pathogens.

All four geo tiers come from the same CDC API call and update on the same
weekly schedule.

The update check compares the current CDC epiweek issue against the
Airflow Variable `fluview_last_issue`. The variable is updated only after
the pull asset has been emitted successfully.
"""

import os
from datetime import datetime

import pendulum
from airflow.models import Variable
from airflow.sdk import Metadata, dag, task
from airflow.sdk.bases.sensor import PokeReturnValue

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_fluview.utils.constants as CONST
from dags.common.asset.utils.data_loading import fetch_fluview_metadata, load_fluview_zip_to_s3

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
        """Poll CDC until the current issue advances past the last downloaded one.

        Returns the full metadata dict as xcom_value so downstream tasks
        don't need to re-fetch it. Stamps a single ``pull_ts`` here so every
        geo tier's ``upload_tier`` call shares one timestamp, rather than each
        computing its own and risking a UTC date rollover between them.
        """
        metadata = fetch_fluview_metadata()
        metadata["pull_ts"] = pendulum.now("UTC").format(GLOBAL_CONST.TIMESTAMP_FORMAT)
        last_issue = int(Variable.get("fluview_last_issue", default_var=0))
        return PokeReturnValue(
            is_done=metadata["issue"] > last_issue,
            xcom_value=metadata,
        )

    @task
    def upload_tier(tier: str, metadata: dict) -> str:
        """Download one geo tier's zip and upload it to S3 unchanged.

        Uses the shared ``metadata["pull_ts"]`` timestamp (stamped once in
        ``check_if_fluview_updated``) so all geo tiers land under the same
        timestamp and date. Returns the S3 key the zip was stored under.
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
