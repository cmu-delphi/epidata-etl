"""Asset DAG for FluView (ILINet / WHO NREVSS) data from CDC.

Produces three assets, one per signal:
  - fluview/ilinet    (ILINet outpatient ILI surveillance)
  - fluview/clinical  (WHO/NREVSS clinical lab test positivity)
  - fluview/public    (WHO/NREVSS public health lab strain counts)

All three signals come from the same CDC API call and update on the same
weekly schedule. Each asset carries a list of S3 keys (one per geo tier:
nat, hhs, cen, sta) so downstream pipeline DAGs know what to read.

The update check compares the current CDC epiweek issue against the
Airflow Variable `fluview_last_issue`. The variable is updated only after
all three assets have been emitted successfully.
"""

import os
from datetime import datetime

import pendulum
from airflow.models import Variable
from airflow.sdk import Asset, Metadata, dag, task
from airflow.sdk.bases.sensor import PokeReturnValue

import dags.common.core.constants as GLOBAL_CONST
from dags.common.asset.utils.data_loading import fetch_fluview_metadata, load_fluview_tier_to_s3

AWS_S3_BUCKET = os.getenv("AWS_S3_BUCKET", "localdev")
AWS_CONN_ID = GLOBAL_CONST.AWS_CONN_ID
PIPELINE_ID = "fluview"
TIERS = ["nat", "hhs", "cen", "sta"]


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
    ilinet_asset = Asset("fluview/ilinet")
    clinical_asset = Asset("fluview/clinical")
    public_asset = Asset("fluview/public")

    @task.sensor(
        poke_interval=60 * 60,
        timeout=24 * 60 * 60,#???
        mode="reschedule",
    )
    def check_if_fluview_updated() -> PokeReturnValue:
        """Poll CDC until the current issue advances past the last downloaded one.

        Returns the full metadata dict as xcom_value so downstream tasks
        don't need to re-fetch it.
        """
        metadata = fetch_fluview_metadata()
        last_issue = int(Variable.get("fluview_last_issue", default_var=0))
        return PokeReturnValue(
            is_done=metadata["issue"] > last_issue,
            xcom_value=metadata,
        )

    @task
    def upload_tier(tier: str, metadata: dict) -> dict[str, str]:
        """Download the zip for one geo tier and upload all 3 signal sheets to S3.

        Returns a dict mapping signal name to S3 key.
        """
        timestamp = pendulum.now("UTC").format(GLOBAL_CONST.TIMESTAMP_FORMAT)
        date_str = pendulum.now("UTC").format("YYYYMMDD")
        season_ids = [metadata["season_id"] - 1, metadata["season_id"]]
        keys = {
            "ilinet": f"{PIPELINE_ID}/{date_str}/ilinet_{tier}_{timestamp}.csv.gz",
            "clinical": f"{PIPELINE_ID}/{date_str}/clinical_{tier}_{timestamp}.csv.gz",
            "public": f"{PIPELINE_ID}/{date_str}/public_{tier}_{timestamp}.csv.gz",
        }
        load_fluview_tier_to_s3(
            aws_conn_id=AWS_CONN_ID,
            tier_id=metadata["tier_ids"][tier],
            location_ids=metadata["location_ids"][tier],
            season_ids=season_ids,
            s3_bucket=AWS_S3_BUCKET,
            s3_key_ilinet=keys["ilinet"],
            s3_key_clinical=keys["clinical"],
            s3_key_public=keys["public"],
        )
        return keys

    @task(outlets=[ilinet_asset])
    def emit_ilinet_asset(tier_results: list[dict], metadata: dict):
        yield Metadata(
            ilinet_asset,
            {"s3_keys": [r["ilinet"] for r in tier_results], "issue": metadata["issue"]},
        )

    @task(outlets=[clinical_asset])
    def emit_clinical_asset(tier_results: list[dict], metadata: dict):
        yield Metadata(
            clinical_asset,
            {"s3_keys": [r["clinical"] for r in tier_results], "issue": metadata["issue"]},
        )

    @task(outlets=[public_asset])
    def emit_public_asset(tier_results: list[dict], metadata: dict):
        yield Metadata(
            public_asset,
            {"s3_keys": [r["public"] for r in tier_results], "issue": metadata["issue"]},
        )

    @task
    def update_last_issue(metadata: dict):
        # Airflow 3's Variable.set requires a string value; issue is an int.
        Variable.set("fluview_last_issue", str(metadata["issue"]))

    metadata = check_if_fluview_updated()
    tier_results = upload_tier.partial(metadata=metadata).expand(tier=TIERS)
    ilinet = emit_ilinet_asset(tier_results, metadata)
    clinical = emit_clinical_asset(tier_results, metadata)
    public = emit_public_asset(tier_results, metadata)
    [ilinet, clinical, public] >> update_last_issue(metadata)


fluview_asset()

if __name__ == "__main__":
    fluview_asset().test()
