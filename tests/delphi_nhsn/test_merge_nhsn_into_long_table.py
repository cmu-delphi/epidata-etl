import pytest

from dags.delphi_nhsn.utils import nhsn_tasks


@pytest.mark.parametrize(
    ("geo_res", "expected_derived"),
    [
        ("state", "FALSE"),
        ("hhs", "FALSE"),
        ("nation", "FALSE"),
        ("census_region", "TRUE"),
        ("census_division", "TRUE"),
    ],
)
def test_delphi_derived_follows_source_geos(mocker, geo_res, expected_derived):
    hook_cls = mocker.patch.object(nhsn_tasks, "PostgresHookDelphi")

    nhsn_tasks.merge_nhsn_into_long_table("staging", "some_signal", geo_res, "main", "20250110")

    sql = hook_cls.return_value.run_template.call_args.kwargs["sql"]
    assert f"{expected_derived} as delphi_derived" in sql
    assert "fill_method" not in sql
