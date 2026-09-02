"""Asset DAG for FluView (ILINet / WHO NREVSS) data from CDC.

Produces three assets, one per CDC sheet:
  - fluview/ilinet             (ILINet outpatient ILI surveillance)
  - fluview/resp_lab_clinical  (clinical lab test positivity)
  - fluview/resp_lab_ph        (public health lab strain counts)

CDC calls the two lab sheets WHO/NREVSS; per CDC's own request we publish them
under the term "resp_lab" instead, since "NREVSS" names the surveillance system
and is used for many other pathogens.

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
    resp_lab_clinical_asset = Asset("fluview/resp_lab_clinical")
    resp_lab_ph_asset = Asset("fluview/resp_lab_ph")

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
        tier's ``upload_tier`` call shares one timestamp, rather than each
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
    def upload_tier(tier: str, metadata: dict) -> dict[str, str]:
        """Download the zip for one geo tier and upload all 3 signal sheets to S3.

        Uses the shared ``metadata["pull_ts"]`` timestamp (stamped once in
        ``check_if_fluview_updated``) so all tiers land under the same
        timestamp and date. Returns a dict mapping signal name to S3 key.
        """
        timestamp = metadata["pull_ts"]
        date_str = timestamp[:8]
        season_ids = [metadata["season_id"] - 1, metadata["season_id"]]
        keys = {
            "ilinet": f"{PIPELINE_ID}/{date_str}/ilinet_{tier}_{timestamp}.csv.gz",
            "resp_lab_clinical": f"{PIPELINE_ID}/{date_str}/resp_lab_clinical_{tier}_{timestamp}.csv.gz",
            "resp_lab_ph": f"{PIPELINE_ID}/{date_str}/resp_lab_ph_{tier}_{timestamp}.csv.gz",
        }
        load_fluview_tier_to_s3(
            aws_conn_id=AWS_CONN_ID,
            tier_id=metadata["tier_ids"][tier],
            location_ids=metadata["location_ids"][tier],
            season_ids=season_ids,
            s3_bucket=AWS_S3_BUCKET,
            s3_key_ilinet=keys["ilinet"],
            s3_key_resp_lab_clinical=keys["resp_lab_clinical"],
            s3_key_resp_lab_ph=keys["resp_lab_ph"],
        )
        return keys

    @task(outlets=[ilinet_asset])
    def emit_ilinet_asset(tier_results: list[dict], metadata: dict):
        yield Metadata(
            ilinet_asset,
            {"s3_keys": [r["ilinet"] for r in tier_results], "issue": metadata["issue"]},
        )

    @task(outlets=[resp_lab_clinical_asset])
    def emit_resp_lab_clinical_asset(tier_results: list[dict], metadata: dict):
        yield Metadata(
            resp_lab_clinical_asset,
            {"s3_keys": [r["resp_lab_clinical"] for r in tier_results], "issue": metadata["issue"]},
        )

    @task(outlets=[resp_lab_ph_asset])
    def emit_resp_lab_ph_asset(tier_results: list[dict], metadata: dict):
        yield Metadata(
            resp_lab_ph_asset,
            {"s3_keys": [r["resp_lab_ph"] for r in tier_results], "issue": metadata["issue"]},
        )

    @task
    def update_last_issue(metadata: dict):
        # Airflow 3's Variable.set requires a string value; issue is an int.
        Variable.set("fluview_last_issue", str(metadata["issue"]))

    metadata = check_if_fluview_updated()
    tier_results = upload_tier.partial(metadata=metadata).expand(tier=TIERS)
    ilinet = emit_ilinet_asset(tier_results, metadata)
    resp_lab_clinical = emit_resp_lab_clinical_asset(tier_results, metadata)
    resp_lab_ph = emit_resp_lab_ph_asset(tier_results, metadata)
    [ilinet, resp_lab_clinical, resp_lab_ph] >> update_last_issue(metadata)


fluview_asset()

if __name__ == "__main__":
    fluview_asset().test()
