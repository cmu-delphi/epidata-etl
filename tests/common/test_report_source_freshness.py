from datetime import date, timedelta
from unittest.mock import MagicMock

import pytest

from dags.common.pipeline.task_groups.versioning import report_source_freshness
from dags.common.pipeline.utils import datadog_metrics as ddm

DAG_SCHEMA = "test_schema"
SOURCE_TABLE = "freshness_source"


@pytest.fixture
def sent_metrics():
    sent = []
    previous_sender = ddm.override_metric_sender_for_testing(
        lambda metric, value, metric_type, tags: sent.append((metric, value, tags))
    )
    yield sent
    ddm.override_metric_sender_for_testing(previous_sender)


@pytest.fixture
def mock_context():
    mock_ti = MagicMock()
    mock_ti.task.render_template.side_effect = lambda value, ctx: value
    return {"ti": mock_ti}


@pytest.fixture
def source_table(pg_hook_delphi):
    pg_hook_delphi.run(f"CREATE TABLE {DAG_SCHEMA}.{SOURCE_TABLE} (time_value DATE)")
    yield
    pg_hook_delphi.run(f"DROP TABLE IF EXISTS {DAG_SCHEMA}.{SOURCE_TABLE}")


def _params(version_table_name="main"):
    return {"dag_schema": DAG_SCHEMA, "source_table_name": SOURCE_TABLE, "version_table_name": version_table_name}


@pytest.mark.usefixtures("source_table")
def test_reports_lag_and_row_count_with_source_tag(pg_hook_delphi, sent_metrics, mock_context):
    latest = date.today() - timedelta(days=3)
    pg_hook_delphi.run(
        f"INSERT INTO {DAG_SCHEMA}.{SOURCE_TABLE} VALUES ('{latest - timedelta(days=7)}'), ('{latest}')"
    )

    report_source_freshness(pg_hook_delphi, _params("aux_data"), mock_context)

    assert [(metric, value) for metric, value, _ in sent_metrics] == [
        ("data_freshness.lag_days", 3),
        ("data_freshness.row_count", 2),
    ]
    for _, _, tags in sent_metrics:
        assert {f"pipeline:{DAG_SCHEMA}", "source:aux_data"} <= set(tags)


@pytest.mark.usefixtures("source_table")
def test_empty_source_reports_row_count_only(pg_hook_delphi, sent_metrics, mock_context):
    report_source_freshness(pg_hook_delphi, _params(), mock_context)

    assert [(metric, value) for metric, value, _ in sent_metrics] == [("data_freshness.row_count", 0)]


def test_missing_source_table_does_not_raise(pg_hook_delphi, sent_metrics, mock_context):
    report_source_freshness(pg_hook_delphi, _params(), mock_context)

    assert sent_metrics == []
