from unittest.mock import MagicMock

import pytest

from dags.common.pipeline.task_groups.versioning import grant_schema_permissions


@pytest.mark.parametrize(
    ("schema_kind", "schema", "shared_schema"),
    [
        ("versioned", "nhsn_versioned", "versioning"),
        ("nowcasts", "nhsn_nowcasts", "nowcast_registry"),
    ],
)
def test_grant_targets_schema_and_shared_schema(schema_kind, schema, shared_schema):
    pg_hook = MagicMock()
    pg_hook.get_first.return_value = (1,)

    grant_schema_permissions(pg_hook, dag_schema="nhsn", role="reader", schema_kind=schema_kind)

    schema_call, shared_call = pg_hook.run_locked.call_args_list
    assert f"GRANT SELECT ON ALL TABLES IN SCHEMA {schema} TO reader" in schema_call.kwargs["ddl_sql"]
    assert f"GRANT SELECT ON ALL TABLES IN SCHEMA {shared_schema} TO reader" in shared_call.kwargs["ddl_sql"]


def test_grant_skips_missing_role():
    pg_hook = MagicMock()
    pg_hook.get_first.return_value = None

    grant_schema_permissions(pg_hook, dag_schema="nhsn", role="reader", schema_kind="nowcasts")

    pg_hook.run_locked.assert_not_called()
