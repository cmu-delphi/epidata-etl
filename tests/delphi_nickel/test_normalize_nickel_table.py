"""Real-postgres tests for include/sql/nickel/normalize_nickel_table.sql's
zip zero-padding step (step 1).

The vendor's raw zip round-trips through an int64 parquet column upstream, so a
genuine 5-digit zip starting with '0' (New England, mid-Atlantic, PR/VI) arrives
here as a 4-character string missing its leading zero -- that case needs
LEFT-padding to restore the true zip. Separately, zips sourced from the
`patient` table are deliberately HIPAA-censored to their first 3 digits, and
those are RIGHT-padded to a representative ZIP3-area code. Length is what
distinguishes the two cases (patient-table censoring only ever produces 3
characters, never 4), so these tests pin that boundary down.
"""

from datetime import date

import polars as pl
import pytest

from dags.delphi_nickel.utils import constants as CONST
from tests.conftest import CONSTS, get_table_data, run_sql_file

SQL = CONSTS.SQL_ROOT / "nickel" / "normalize_nickel_table.sql"
SRC = f"nickel_norm_src__{CONSTS.DEFAULT_DS_NODASH}"
OUT = f"nickel_norm_out__{CONSTS.DEFAULT_DS_NODASH}"

# Matches the params dict nickel.py's normalize_nickel_table task actually
# passes, just pointed at test_schema/SRC/OUT instead of the pipeline's tables.
PARAMS = {
    "params": {
        "source": "test_schema",
        "from_table_name": SRC,
        "to_table_name": OUT,
        "now": "2026-01-01",
        "geo_cols": list(CONST.RAW_LOCATION_COLUMNS.keys()) + ["age_group"],
        "encountertypes_to_keep": tuple(CONST.ENCOUNTERTYPES_MAP.keys()),
        "encountertype_map": list(CONST.ENCOUNTERTYPES_MAP.items()),
        "encountertype_groups": list(set(CONST.ENCOUNTERTYPES_MAP.values())),
        "signal_columns": list(CONST.VALUE_COLUMNS.keys()),
        "key_columns": list(CONST.KEY_COLUMNS.keys()),
    }
}

SCHEMA_TYPES = {
    "reference_date": "date",
    "state": "text",
    "zip": "text",
    "encountertype": "text",
    "age_group": "text",
    **{col: "float4" for col in CONST.VALUE_COLUMNS},
}


def _write_src(pg_hook, rows: list[tuple[str, str, str]]):
    """rows: (state, zip, age_group). Each row gets its own time_value so every
    row is its own group (the pivot step groups by all key_columns but
    encountertype), and a single kept encountertype so nothing gets dropped by
    step 4 or collapsed by the pivot's SUM.
    """
    df = pl.DataFrame(
        {
            "reference_date": [date(2025, 11, day + 1) for day in range(len(rows))],
            "state": [r[0] for r in rows],
            "zip": [r[1] for r in rows],
            "encountertype": ["delphi_IP"] * len(rows),
            "age_group": [r[2] for r in rows],
            **{col: [1.0] * len(rows) for col in CONST.VALUE_COLUMNS},
        },
        strict=False,
    )
    pg_hook.write_polars_df_to_postgres(df, f"test_schema.{SRC}", schema_types=SCHEMA_TYPES, mode="drop-create")


@pytest.fixture(autouse=True)
def _cleanup(pg_hook_delphi):
    pg_hook_delphi.log_sql = False
    yield
    pg_hook_delphi.run(
        f"DROP TABLE IF EXISTS test_schema.{SRC};"
        f" DROP TABLE IF EXISTS test_schema.{OUT};"
        f" DROP TABLE IF EXISTS test_schema.{OUT}_pivoted;"
    )


def _zips_by_state(pg_hook) -> dict[str, str]:
    """geo_value is CONCAT_WS(',', state, zip, age_group) -- pull the zip back
    out of it, keyed by state (each test uses one row per state)."""
    df = get_table_data(pg_hook, f"test_schema.{OUT}", "polars")
    out = {}
    for geo_value in df["geo_value"].to_list():
        state, zip_, _age_group = geo_value.split(",")
        out[state] = zip_
    return out


def test_left_pads_zip_missing_leading_zero(pg_hook_delphi):
    """A real 5-digit zip that lost its leading zero upstream (e.g. Massachusetts
    02101 stored as int64 2101) arrives as a 4-character string -- it must be
    LEFT-padded back to 02101, not right-padded into the wrong code 21010."""
    _write_src(pg_hook_delphi, [("MA", "2101", "All")])
    run_sql_file(pg_hook_delphi, SQL, PARAMS)

    assert _zips_by_state(pg_hook_delphi)["MA"] == "02101"


def test_right_pads_three_digit_censored_zip(pg_hook_delphi):
    """A genuine patient-table HIPAA-censored zip (first 3 digits only) is
    right-padded to a representative ZIP3-area code -- unchanged behavior."""
    _write_src(pg_hook_delphi, [("PR", "601", "All")])
    run_sql_file(pg_hook_delphi, SQL, PARAMS)

    assert _zips_by_state(pg_hook_delphi)["PR"] == "60100"


def test_leaves_full_five_digit_zip_untouched(pg_hook_delphi):
    """An already-correctly-formatted 5-digit zip passes through unchanged."""
    _write_src(pg_hook_delphi, [("CA", "94040", "All")])
    run_sql_file(pg_hook_delphi, SQL, PARAMS)

    assert _zips_by_state(pg_hook_delphi)["CA"] == "94040"


def test_four_vs_three_digit_zips_padded_in_opposite_directions(pg_hook_delphi):
    """Both cases together, in one table, to pin down that length alone -- not
    state or any other column -- decides the padding direction."""
    _write_src(
        pg_hook_delphi,
        [
            ("MA", "2101", "All"),  # 4 chars -> left-pad -> "02101"
            ("CT", "6001", "All"),  # 4 chars -> left-pad -> "06001"
            ("PR", "601", "All"),  # 3 chars -> right-pad -> "60100"
        ],
    )
    run_sql_file(pg_hook_delphi, SQL, PARAMS)

    zips = _zips_by_state(pg_hook_delphi)
    assert zips["MA"] == "02101"
    assert zips["CT"] == "06001"
    assert zips["PR"] == "60100"
