import pytest

from dags.delphi_nhsn.utils import nhsn_tasks


@pytest.mark.parametrize(
    ("geo_res", "expected_fill"),
    [
        ("state", "source"),
        ("hhs", "source"),
        ("nation", "source"),
        ("census_region", "zero"),
        ("census_division", "zero"),
    ],
)
def test_fill_method_follows_extract_only_geos(mocker, geo_res, expected_fill):
    hook_cls = mocker.patch.object(nhsn_tasks, "PostgresHookDelphi")

    nhsn_tasks.merge_nhsn_into_long_table("staging", "some_signal", geo_res, "main", "20250110")

    sql = hook_cls.return_value.run_template.call_args.kwargs["sql"]
    assert f"'{expected_fill}' as fill_method" in sql
