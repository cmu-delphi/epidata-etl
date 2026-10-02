"""Tests for nickel's task helpers: the publish keep list and the nested-geo guard.

The nested-geo guard runs against the reduced (Arizona) 20200101 crosswalk
fixture, which carries state, hhs and nation but not the census geos.
"""

import pytest

import dags.delphi_nickel.utils.constants as CONST
from dags.delphi_nickel.utils.nickel_tasks import raise_on_non_nested_geos, read_keep_keys
from tests.common.geomap.utils import load_reduced_crosswalk_df  # noqa: F401  (pytest fixture)

CROSSWALK = "test_schema.crosswalk_20200101"
NESTED = ["hhs", "nation"]


def test_read_keep_keys_matches_csv_shape():
    keys = read_keep_keys()
    with CONST.KEEP_GEOS_LIST_PATH.open() as keep_file:
        data_lines = sum(1 for line in keep_file if line.strip()) - 1
    assert len(keys) == data_lines > 0
    assert all(len(key) == 4 and all(field for field in key) for key in keys)
    assert {key[0] for key in keys} <= set(CONST.CENSORED_GEOS)


def test_nested_geo_guard_passes_on_nested_crosswalk(pg_hook_delphi, load_reduced_crosswalk_df):
    raise_on_non_nested_geos(pg_hook_delphi, CROSSWALK, NESTED)


def test_nested_geo_guard_rejects_split_state(pg_hook_delphi, load_reduced_crosswalk_df):
    # A state whose hhs pair carries less than its whole population is split
    # across hhs regions in the crosswalk.
    pg_hook_delphi.run(f"UPDATE {CROSSWALK}_pairs SET pop = pop - 1 WHERE from_type = 'state' AND to_type = 'hhs'")
    with pytest.raises(ValueError, match="hhs"):
        raise_on_non_nested_geos(pg_hook_delphi, CROSSWALK, NESTED)


def test_nested_geo_guard_rejects_missing_state(pg_hook_delphi, load_reduced_crosswalk_df):
    pg_hook_delphi.run(f"DELETE FROM {CROSSWALK}_pairs WHERE from_type = 'state' AND to_type = 'nation'")
    with pytest.raises(ValueError, match="nation"):
        raise_on_non_nested_geos(pg_hook_delphi, CROSSWALK, NESTED)
