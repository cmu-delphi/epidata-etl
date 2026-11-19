"""Tests for _operator_userid in dags/delphi_utility_dags.py: who an operator DAG run is recorded as."""

from types import SimpleNamespace

import pytest

from dags.delphi_utility_dags import _operator_userid


def context(userid, triggering_user_name):
    return {"params": {"userid": userid}, "dag_run": SimpleNamespace(triggering_user_name=triggering_user_name)}


def test_userid_param_wins_over_triggering_user():
    assert _operator_userid(context("dsweber2", "astro-api-token")) == "dsweber2"


def test_falls_back_to_triggering_user():
    assert _operator_userid(context(None, "someone")) == "someone"


def test_refuses_without_any_user():
    with pytest.raises(ValueError, match="userid"):
        _operator_userid(context(None, None))
