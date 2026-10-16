"""Tests that the pools that deploys create match the pool constants in dags/common/core/constants.py."""

import re
from pathlib import Path

import pytest
import yaml

import dags.common.core.constants as GLOBAL_CONST

REPO_ROOT = Path(__file__).resolve().parents[2]
DEPLOY_WORKFLOWS = sorted((REPO_ROOT / ".github" / "workflows").glob("deploy-*.yml"))


def test_local_settings_nowcast_pool_matches_constants():
    settings = yaml.safe_load((REPO_ROOT / "airflow_settings.yaml").read_text())
    pools = {pool["pool_name"]: pool["pool_slot"] for pool in settings["airflow"]["pools"]}
    assert pools[GLOBAL_CONST.NOWCAST_POOL] == GLOBAL_CONST.NOWCAST_POOL_SLOTS


@pytest.mark.parametrize("workflow", DEPLOY_WORKFLOWS, ids=lambda path: path.name)
def test_deploy_workflow_nowcast_pool_matches_constants(workflow):
    match = re.search(rf'"name": "{GLOBAL_CONST.NOWCAST_POOL}",\s*"slots": (\d+)', workflow.read_text())
    assert match is not None, f"{workflow.name} does not create the {GLOBAL_CONST.NOWCAST_POOL} pool"
    assert int(match.group(1)) == GLOBAL_CONST.NOWCAST_POOL_SLOTS
