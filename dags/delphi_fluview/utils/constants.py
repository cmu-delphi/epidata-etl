"""Constants for the FluView (ILINet / respiratory lab) S3 -> Postgres pipeline.

Design decisions live in ``dags/delphi_fluview/RESEARCH.md`` and the official
spec ``INDICATOR_ANALYSIS_SUMMARY.md``. Key ones the code below encodes:

- One long table *per CDC sheet*, all in the ``fluview_versioned`` schema:
  ``ilinet`` / ``resp_lab_clinical`` / ``resp_lab_ph``. Each is a separate
  cast-api source (``fluview_ilinet`` / ``fluview_resp_lab_clinical`` /
  ``fluview_resp_lab_ph``), the same one-DAG-many-versioned-tables pattern
  claims_data uses (RESEARCH §0).
- CDC labels the two lab sheets WHO/NREVSS, but asked us to publish them under
  ``resp_lab`` instead: "NREVSS" names the surveillance system and is reused for
  many other pathogens, so it is the wrong label for these flu-specific tables.
  ``resp_lab`` is the umbrella term; ``resp_lab_clinical`` is the clinical-lab
  sheet and ``resp_lab_ph`` the public-health-lab sheet.
- Every table has the vanilla cast-api base shape
  ``(signal, geo_type, geo_value, fill_method, time_value, value)`` + report_time.
- Everything else is folded into the ``signal`` name (Option A, RESEARCH §10): flu
  type/subtype and ILINet age buckets are part of the signal string, so there are
  no extra key columns. Signal names carry no sheet prefix -- the source name
  already says which sheet a signal came from.
- The resp_lab_ph sheet's *state* tier is seasonal (SEASON_DESCRIPTION) while
  every other tier/sheet is weekly (YEAR, WEEK) -- RESEARCH §2/§11. Every raw
  table carries all three time columns (year, week, season); a sheet/tier that
  doesn't use one just loads it as an empty string, so one raw table and one
  normalize step cover both time shapes.
"""

import re

from airflow.sdk import Asset

PIPELINE_ID = "fluview"

# The asset DAG (fluview_asset.py) emits one asset per sheet, each carrying
# ``{"s3_keys": [<one key per geo tier>], "issue": <epiweek int>}``.
ILINET_ASSET = Asset("fluview/ilinet")
RESP_LAB_CLINICAL_ASSET = Asset("fluview/resp_lab_clinical")
RESP_LAB_PH_ASSET = Asset("fluview/resp_lab_ph")

# CDC header text -> raw-table column name. One dict covers all three sheets; names
# never collide across sheets. A header name missing here fails the pull loudly.
CDC_TO_RAW_COLUMN = {
    "REGION TYPE": "region_type",
    "REGION": "region",
    "YEAR": "year",
    "WEEK": "week",
    "SEASON_DESCRIPTION": "season",
    "% WEIGHTED ILI": "pct_weighted_ili",
    "%UNWEIGHTED ILI": "pct_unweighted_ili",
    "AGE 0-4": "age_0_4",
    "AGE 25-49": "age_25_49",
    "AGE 25-64": "age_25_64",
    "AGE 5-24": "age_5_24",
    "AGE 50-64": "age_50_64",
    "AGE 65": "age_65",
    "ILITOTAL": "ilitotal",
    "NUM. OF PROVIDERS": "num_providers",
    "TOTAL PATIENTS": "total_patients",
    "TOTAL SPECIMENS": "total_specimens",
    "TOTAL A": "total_a",
    "TOTAL B": "total_b",
    "PERCENT POSITIVE": "pct_positive",
    "PERCENT A": "pct_a",
    "PERCENT B": "pct_b",
    "A (2009 H1N1)": "a_h1n1_2009",
    "A (H3)": "a_h3",
    "A (Subtyping not Performed)": "a_no_subtype",
    "B": "b",
    "BVic": "b_vic",
    "BYam": "b_yam",
    "H3N2v": "h3n2v",
    "A (H5)": "a_h5",
}

# Replay files carry the issue in the name; live files do not.
S3_KEY_METADATA_RE = re.compile(r"^(ilinet|resp_lab_clinical|resp_lab_ph)_(nat|hhs|cen|sta)(?:_(\d{6}))?$")
IGNORED_FILES: set[str] = set()

# --------------------------------------------------------------------------- #
# Raw-table column names (safe snake_case).
#
# The pull step reads the CDC header off line 2 of each sheet and maps every
# name through CDC_TO_RAW_COLUMN, so list order here no longer needs to match
# the CDC header order -- these lists just define which columns the raw table
# has. A given file may carry only a subset of them: e.g. a_h5 is absent from
# public-health-lab sheets before issue 202431, and every sheet carries all
# three time columns (year, week, season) even though only one time shape
# ever has real values -- reshape_sheet loads the rest as empty strings.
# --------------------------------------------------------------------------- #

# Every raw column list has this shape.
TIME_COLUMNS = ["year", "week", "season"]

# ILINet.csv
ILINET_COLUMNS = [
    "region_type",
    "region",
    *TIME_COLUMNS,
    "pct_weighted_ili",
    "pct_unweighted_ili",
    "age_0_4",
    "age_25_49",
    "age_25_64",
    "age_5_24",
    "age_50_64",
    "age_65",
    "ilitotal",
    "num_providers",
    "total_patients",
]

# ICL_NREVSS_Clinical_Labs.csv
RESP_LAB_CLINICAL_COLUMNS = [
    "region_type",
    "region",
    *TIME_COLUMNS,
    "total_specimens",
    "total_a",
    "total_b",
    "pct_positive",
    "pct_a",
    "pct_b",
]

# ICL_NREVSS_Public_Health_Labs.csv -- nat/hhs/cen tiers are weekly (YEAR, WEEK);
# the state tier is seasonal (SEASON_DESCRIPTION) instead. Both land in one raw
# table: a weekly row's season is empty and a seasonal row's year/week are empty.
RESP_LAB_PH_COLUMNS = [
    "region_type",
    "region",
    *TIME_COLUMNS,
    "total_specimens",
    "a_h1n1_2009",
    "a_h3",
    "a_no_subtype",
    "b",
    "b_vic",
    "b_yam",
    "h3n2v",
    "a_h5",
]

# --------------------------------------------------------------------------- #
# Signal vocabulary (RESEARCH §10.1). Each entry maps a raw column to the
# published ``signal`` name. ``exclude_geo_types`` is an optional list of geo
# types to null the column out for before melting (used to drop state-level
# weighted ILI per the spec: state values aren't comparable, so we don't
# publish or fall back to unweighted).
#
# Signal names are *not* prefixed with the sheet name: each sheet is published as
# its own cast-api source (``fluview_ilinet`` / ``fluview_resp_lab_clinical`` /
# ``fluview_resp_lab_ph``), so the source already carries that information and a
# ``resp_lab_clinical_pct_positive`` inside ``fluview_resp_lab_clinical`` would
# just stutter.
# --------------------------------------------------------------------------- #

ILINET_SIGNALS = {
    # % weighted ILI is systematically suppressed at the state level and the
    # spec says state values aren't comparable -- drop them rather than fall back.
    "pct_weighted_ili": {"signal": "wili", "exclude_geo_types": ["state"]},
    "pct_unweighted_ili": {"signal": "ili"},
    "ilitotal": {"signal": "num_ili"},
    "num_providers": {"signal": "num_providers"},
    "total_patients": {"signal": "num_patients"},
    # Age-split ILI numerators. DB naming follows the age *range*, not the CSV
    # column order (RESEARCH §11). age_25_64 is the intentionally overlapping bucket.
    "age_0_4": {"signal": "num_ili_age_0_4"},
    "age_5_24": {"signal": "num_ili_age_5_24"},
    "age_25_64": {"signal": "num_ili_age_25_64"},
    "age_25_49": {"signal": "num_ili_age_25_49"},
    "age_50_64": {"signal": "num_ili_age_50_64"},
    "age_65": {"signal": "num_ili_age_65"},
}

RESP_LAB_CLINICAL_SIGNALS = {
    "total_specimens": {"signal": "total_specimens"},
    "total_a": {"signal": "positive_a"},
    "total_b": {"signal": "positive_b"},
    "pct_positive": {"signal": "pct_positive"},
    "pct_a": {"signal": "pct_positive_a"},
    "pct_b": {"signal": "pct_positive_b"},
}

# Shared by the weekly and seasonal public-health-lab tables (same value columns).
RESP_LAB_PH_SIGNALS = {
    "total_specimens": {"signal": "total_specimens"},
    "a_h1n1_2009": {"signal": "positive_a_h1n1_2009"},
    "a_h3": {"signal": "positive_a_h3"},
    "a_h5": {"signal": "positive_a_h5"},  # new since the old pipeline
    "a_no_subtype": {"signal": "positive_a_no_subtype"},
    "h3n2v": {"signal": "positive_a_h3n2v"},
    "b": {"signal": "positive_b"},
    "b_vic": {"signal": "positive_b_vic"},
    "b_yam": {"signal": "positive_b_yam"},
}

# --------------------------------------------------------------------------- #
# Long table + versioning schema (identical shape to nrevss, and identical for
# all three sheets).
# --------------------------------------------------------------------------- #
LONG_TABLE_PRIMARY_KEYS = {
    "signal": "TEXT",
    "geo_type": "TEXT",
    "geo_value": "TEXT",
    "fill_method": "TEXT",
    "time_value": "DATE",
}
LONG_TABLE_COLUMNS = {
    **LONG_TABLE_PRIMARY_KEYS,
    "value": "DOUBLE PRECISION",
}

VERSIONING_SCHEMA = {
    "column_types": LONG_TABLE_COLUMNS,
    "primary_keys": list(LONG_TABLE_PRIMARY_KEYS.keys()),
    "value_columns": ["value"],
    # No extra key columns (Option A), so the base key set is the metadata key set.
    "metadata_keys": ["signal", "fill_method", "geo_type", "geo_value"],
    "partition_values": None,
}

# --------------------------------------------------------------------------- #
# New York reconstruction.
#
# CDC never emits a full New York row: it reports "New York" (== NY *excluding*
# NYC, mapped to 'ny_minus_nyc') and "New York City" ('nyc') separately. The old
# epidata pipeline synthesized a combined 'ny' from the two. We do the same, now
# directly on the normalized wide table (raw-column terms, before the melt):
#   - most columns  -> straight sum of the nyc + ny_minus_nyc values;
#   - rate columns  -> recomputed as a pooled ratio from the summed
#                      numerator/denominator (NOT an average of the two rates);
#   - null columns  -> not reconstructed for ny at all (e.g. wILI, which isn't
#                      published at the state level in the first place).
#
# Both parts must be present for a given (column, week) or that ny cell is
# skipped -- a partial sum would understate the state.
#
# Each sheet reconstructs NY from its *own* normalized table; every rate
# column's numerator and denominator live in the same sheet, so no cross-sheet
# read is needed and the three tables stay independent.
# --------------------------------------------------------------------------- #

# raw column -> pooled ratio: scale * SUM(numerators) / SUM(denominator)
ILINET_NY_RATE_COLUMNS = {
    "pct_unweighted_ili": {"numerators": ["ilitotal"], "denominator": "total_patients", "scale": 100},
}
# wILI is systematically suppressed at the state level -- no ny value either.
ILINET_NY_NULL_COLUMNS = ["pct_weighted_ili"]

RESP_LAB_CLINICAL_NY_RATE_COLUMNS = {
    "pct_positive": {"numerators": ["total_a", "total_b"], "denominator": "total_specimens", "scale": 100},
    "pct_a": {"numerators": ["total_a"], "denominator": "total_specimens", "scale": 100},
    "pct_b": {"numerators": ["total_b"], "denominator": "total_specimens", "scale": 100},
}
RESP_LAB_CLINICAL_NY_NULL_COLUMNS: list[str] = []

# The public-health-lab sheet publishes only specimen/positive counts -- all additive.
RESP_LAB_PH_NY_RATE_COLUMNS: dict[str, dict] = {}
RESP_LAB_PH_NY_NULL_COLUMNS: list[str] = []


def _ny_sum_columns(columns: list[str], rate_columns: dict, null_columns: list[str]) -> list[str]:
    """Every value column that isn't a rate or excluded -> straight-summed for ny."""
    return [c for c in columns if c not in rate_columns and c not in null_columns]


# fill_method marking the reconstructed geo (nyc/ny_minus_nyc keep 'source').
# Follows the project convention of flagging derived rows via fill_method
# (cf. nssp geomap).
NY_FILL_METHOD = "nyc_plus_ny_minus_nyc"

# --------------------------------------------------------------------------- #
# Sheet registry.
#
# One CDC download feeds three sheets, and each sheet is published as its own
# cast-api source backed by its own versioned table in the shared
# ``fluview_versioned`` schema (same pattern as claims_data's inpatient_adm /
# outpatient_ov). ``version_table_name`` is what cast-api's SOURCE_TO_TABLE_NAME
# points at:
#
#   fluview_ilinet   -> fluview_versioned.ilinet
#   fluview_resp_lab_clinical -> fluview_versioned.resp_lab_clinical
#   fluview_resp_lab_ph       -> fluview_versioned.resp_lab_ph
#
# Splitting is not cosmetic: the public-health-lab *state* tier is seasonal, so
# its time_value is always week 40. Keeping it in a shared table would drag the
# coverage/time-range metadata of ILINet and the clinical labs along with it.
# --------------------------------------------------------------------------- #
SHEETS = {
    "ilinet": {
        "asset": ILINET_ASSET,
        "version_table_name": "ilinet",
        "columns": ILINET_COLUMNS,
        "signals": ILINET_SIGNALS,
        "ny_rate_columns": ILINET_NY_RATE_COLUMNS,
        "ny_null_columns": ILINET_NY_NULL_COLUMNS,
        "ny_sum_columns": _ny_sum_columns(list(ILINET_SIGNALS), ILINET_NY_RATE_COLUMNS, ILINET_NY_NULL_COLUMNS),
    },
    "resp_lab_clinical": {
        "asset": RESP_LAB_CLINICAL_ASSET,
        "version_table_name": "resp_lab_clinical",
        "columns": RESP_LAB_CLINICAL_COLUMNS,
        "signals": RESP_LAB_CLINICAL_SIGNALS,
        "ny_rate_columns": RESP_LAB_CLINICAL_NY_RATE_COLUMNS,
        "ny_null_columns": RESP_LAB_CLINICAL_NY_NULL_COLUMNS,
        "ny_sum_columns": _ny_sum_columns(
            list(RESP_LAB_CLINICAL_SIGNALS), RESP_LAB_CLINICAL_NY_RATE_COLUMNS, RESP_LAB_CLINICAL_NY_NULL_COLUMNS
        ),
    },
    "resp_lab_ph": {
        "asset": RESP_LAB_PH_ASSET,
        "version_table_name": "resp_lab_ph",
        "columns": RESP_LAB_PH_COLUMNS,
        "signals": RESP_LAB_PH_SIGNALS,
        "ny_rate_columns": RESP_LAB_PH_NY_RATE_COLUMNS,
        "ny_null_columns": RESP_LAB_PH_NY_NULL_COLUMNS,
        "ny_sum_columns": _ny_sum_columns(
            list(RESP_LAB_PH_SIGNALS), RESP_LAB_PH_NY_RATE_COLUMNS, RESP_LAB_PH_NY_NULL_COLUMNS
        ),
    },
}
