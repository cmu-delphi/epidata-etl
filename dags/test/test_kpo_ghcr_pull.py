"""Smoke test DAG for verifying GHCR image pull auth via KubernetesPodOperator on Astro."""

import os
import importlib
from datetime import datetime

from airflow.configuration import conf
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from airflow.sdk import dag, task

KPO_GHCR_TEST_IMAGE = os.getenv(
    "KPO_GHCR_TEST_IMAGE",
    "ghcr.io/cmu-delphi/epidata-etl-nowcast_r:bc-add-container-build-ci",
)
KPO_GHCR_TEST_PULL_SECRET = os.getenv("DELPHI_GHCR_IMAGE_PULL_SECRET_NAME", "").strip()
KPO_TEST_NAMESPACE = conf.get("kubernetes", "NAMESPACE", fallback="default")


def _kpo_pull_secrets():
    if not KPO_GHCR_TEST_PULL_SECRET:
        return None
    k8s_models = importlib.import_module("kubernetes.client.models")
    return [k8s_models.V1LocalObjectReference(name=KPO_GHCR_TEST_PULL_SECRET)]


@dag(
    dag_id="test_kpo_ghcr_pull",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    tags=["dev", "tests", "kpo", "ghcr"],
)
def test_kpo_ghcr_pull():
    @task
    def log_kpo_pull_config():
        print("KPO GHCR pull smoke test config:")
        print(f"  namespace: {KPO_TEST_NAMESPACE}")
        print(f"  image: {KPO_GHCR_TEST_IMAGE}")
        print(f"  uses_ghcr: {KPO_GHCR_TEST_IMAGE.startswith('ghcr.io/')}")
        print(f"  pull_secret_name: {KPO_GHCR_TEST_PULL_SECRET or '<empty>'}")
        print(f"  has_pull_secret: {bool(KPO_GHCR_TEST_PULL_SECRET)}")

        if KPO_GHCR_TEST_IMAGE.startswith("ghcr.io/") and not KPO_GHCR_TEST_PULL_SECRET:
            raise ValueError(
                "DELPHI_GHCR_IMAGE_PULL_SECRET_NAME is empty while testing a ghcr.io image. "
                "Set the secret name so Kubernetes can authenticate image pulls."
            )

    kpo_smoke = KubernetesPodOperator(
        task_id="kpo_pull_smoke",
        name="kpo-pull-smoke",
        namespace=KPO_TEST_NAMESPACE,
        image=KPO_GHCR_TEST_IMAGE,
        cmds=["Rscript"],
        arguments=["--version"],
        in_cluster=True,
        get_logs=True,
        log_events_on_failure=True,
        image_pull_secrets=_kpo_pull_secrets(),
        labels={
            "app.kubernetes.io/name": "epidata-etl",
            "app.kubernetes.io/component": "kpo-pull-smoke",
        },
    )

    log_kpo_pull_config() >> kpo_smoke


test_kpo_ghcr_pull()

if __name__ == "__main__":
    test_kpo_ghcr_pull().test()
