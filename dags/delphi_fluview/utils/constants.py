"""Constants for the FluView pipeline.

Holds the CDC header mapping, the raw column lists, the signal vocabulary,
the New York reconstruction rules and the ``SHEETS`` registry the pipeline
loops over. ``README.md`` explains the pipeline and defines the terms;
``INDICATOR_ANALYSIS_SUMMARY.md`` records the naming and geo decisions.
"""

import os
import re

from airflow.sdk import Asset

from dags.common.core import constants as GLOBAL_CONST

# Name this unique to your DAG, so we can target this setting in our Astro deploys.
SCHEDULE_OVERRIDE = os.getenv("FLUVIEW_ASSET_SCHEDULE", None)
# Continuous everywhere except local, where it's manual (set FLUVIEW_ASSET_SCHEDULE to override).
SCHEDULE = SCHEDULE_OVERRIDE or (None if GLOBAL_CONST.RUNTIME_ENVIRONMENT == "local" else "@continuous")

PIPELINE_ID = "fluview"

# The asset DAG (fluview_asset.py) emits one event carrying
# ``{"s3_keys": [<one zip key per geo tier>]}``.
PULL_ASSET = Asset("fluview/pull")

GEO_TIERS = ("nat", "hhs", "cen", "sta")

# CDC header text -> raw-table column name. One dict covers all three sheets; names
# never collide across sheets. A header name missing here fails the pull.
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
S3_KEY_METADATA_RE = re.compile(r"^(nat|hhs|cen|sta)(?:_(\d{6}))?$")
IGNORED_FILES: set[str] = set()

# Zip member name -> sheet, matched by suffix: lab members are WHO_NREVSS_* before
# 2026 and ICL_NREVSS_* after.
SHEET_MEMBER_SUFFIXES = {
    "ILINet.csv": "ilinet",
    "NREVSS_Clinical_Labs.csv": "resp_lab_clinical",
    "NREVSS_Public_Health_Labs.csv": "resp_lab_ph",
}

# --------------------------------------------------------------------------- #
# Raw-table column lists (safe snake_case). Order is the raw table's column
# order, not the CDC header order; the pull maps header names through
# CDC_TO_RAW_COLUMN. A file may carry a subset (a_h5 is absent before issue
# 202431); missing columns load as empty strings.
# --------------------------------------------------------------------------- #

# Every raw table has all three so weekly and seasonal rows share one table.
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

# *NREVSS_Clinical_Labs.csv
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

# *NREVSS_Public_Health_Labs.csv. The nat/hhs/cen geo tiers are weekly (YEAR, WEEK);
# the state geo tier is seasonal (SEASON_DESCRIPTION). Both land in one raw table.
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
# Signal vocabulary: raw column -> published ``signal`` name plus an optional
# ``age_group`` (default ``ALL_AGES``). ``exclude_geo_types`` nulls the column for
# those geo types before the melt. Signal names carry no sheet prefix because
# each sheet is its own cast-api source (README "Three tables, one DAG").
# --------------------------------------------------------------------------- #

# age_group value for rows not split by age; same vocabulary as pophive/nickel.
ALL_AGES = "all"

ILINET_SIGNALS = {
    # State-level weighted ILI is suppressed by CDC and not comparable; drop it.
    "pct_weighted_ili": {"signal": "wili", "exclude_geo_types": ["state"]},
    "pct_unweighted_ili": {"signal": "ili"},
    "ilitotal": {"signal": "num_ili"},
    "num_providers": {"signal": "num_providers"},
    "total_patients": {"signal": "num_patients"},
    # Age strata of num_ili. 25-64 is a retired coarser band that overlaps 25-49 and 50-64.
    "age_0_4": {"signal": "num_ili", "age_group": "0-4"},
    "age_5_24": {"signal": "num_ili", "age_group": "5-24"},
    "age_25_64": {"signal": "num_ili", "age_group": "25-64"},
    "age_25_49": {"signal": "num_ili", "age_group": "25-49"},
    "age_50_64": {"signal": "num_ili", "age_group": "50-64"},
    "age_65": {"signal": "num_ili", "age_group": "65+"},
}

RESP_LAB_CLINICAL_SIGNALS = {
    "total_specimens": {"signal": "total_specimens"},
    "total_a": {"signal": "positive_a"},
    "total_b": {"signal": "positive_b"},
    "pct_positive": {"signal": "pct_positive"},
    "pct_a": {"signal": "pct_positive_a"},
    "pct_b": {"signal": "pct_positive_b"},
}

# The weekly and seasonal geo tiers share these value columns.
RESP_LAB_PH_SIGNALS = {
    "total_specimens": {"signal": "total_specimens"},
    "a_h1n1_2009": {"signal": "positive_a_h1n1_2009"},
    "a_h3": {"signal": "positive_a_h3"},
    "a_h5": {"signal": "positive_a_h5"},  # not captured by the legacy pipeline
    "a_no_subtype": {"signal": "positive_a_no_subtype"},
    "h3n2v": {"signal": "positive_a_h3n2v"},
    "b": {"signal": "positive_b"},
    "b_vic": {"signal": "positive_b_vic"},
    "b_yam": {"signal": "positive_b_yam"},
}

# --------------------------------------------------------------------------- #
# Long table and versioning schema, identical for all three sheets.
# --------------------------------------------------------------------------- #
LONG_TABLE_PRIMARY_KEYS = {
    "signal": "TEXT",
    "geo_type": "TEXT",
    "geo_value": "TEXT",
    "age_group": "TEXT",
    "fill_method": "TEXT",
    "time_value": "DATE",
}
LONG_TABLE_COLUMNS = {
    **LONG_TABLE_PRIMARY_KEYS,
    "delphi_derived": "BOOLEAN NOT NULL",
    "value": "DOUBLE PRECISION",
}

VERSIONING_SCHEMA = {
    "column_types": LONG_TABLE_COLUMNS,
    "primary_keys": list(LONG_TABLE_PRIMARY_KEYS.keys()),
    "value_columns": ["value"],
    # Flu subtype is folded into the signal name; age is its own key.
    "metadata_keys": ["signal", "age_group", "fill_method", "geo_type", "geo_value"],
    "attribute_columns": ["delphi_derived"],
    "partition_values": None,
}

# --------------------------------------------------------------------------- #
# New York reconstruction. CDC reports 'nyc' and 'ny_minus_nyc' but no full
# 'ny'; reconstruct_ny.sql builds one per week on each normalized table. Sum
# columns are added, rate columns are pooled ratios, null columns get no ny
# value. See README "reconstruct_ny".
# --------------------------------------------------------------------------- #

# raw column -> pooled ratio: scale * SUM(numerators) / SUM(denominator)
ILINET_NY_RATE_COLUMNS = {
    "pct_unweighted_ili": {"numerators": ["ilitotal"], "denominator": "total_patients", "scale": 100},
}
# Weighted ILI is not published at state level, so ny gets none either.
ILINET_NY_NULL_COLUMNS = ["pct_weighted_ili"]

RESP_LAB_CLINICAL_NY_RATE_COLUMNS = {
    "pct_positive": {"numerators": ["total_a", "total_b"], "denominator": "total_specimens", "scale": 100},
    "pct_a": {"numerators": ["total_a"], "denominator": "total_specimens", "scale": 100},
    "pct_b": {"numerators": ["total_b"], "denominator": "total_specimens", "scale": 100},
}
RESP_LAB_CLINICAL_NY_NULL_COLUMNS: list[str] = []

# The public health lab sheet has only counts, all additive.
RESP_LAB_PH_NY_RATE_COLUMNS: dict[str, dict] = {}
RESP_LAB_PH_NY_NULL_COLUMNS: list[str] = []


def _ny_sum_columns(columns: list[str], rate_columns: dict, null_columns: list[str]) -> list[str]:
    """Value columns that are neither rate nor null columns; summed for ny."""
    return [c for c in columns if c not in rate_columns and c not in null_columns]


# fill_method on reconstructed ny rows; nyc and ny_minus_nyc keep 'source'.
NY_FILL_METHOD = "nyc_plus_ny_minus_nyc"

# --------------------------------------------------------------------------- #
# Sheet registry. The pipeline tasks loop over it; each sheet is versioned into
# fluview_versioned.<version_table_name>, which its cast-api source reads. See
# README "Three tables, one DAG" for why the sheets are kept apart.
# --------------------------------------------------------------------------- #
SHEETS = {
    "ilinet": {
        "version_table_name": "ilinet",
        "columns": ILINET_COLUMNS,
        "signals": ILINET_SIGNALS,
        "ny_rate_columns": ILINET_NY_RATE_COLUMNS,
        "ny_null_columns": ILINET_NY_NULL_COLUMNS,
        "ny_sum_columns": _ny_sum_columns(list(ILINET_SIGNALS), ILINET_NY_RATE_COLUMNS, ILINET_NY_NULL_COLUMNS),
    },
    "resp_lab_clinical": {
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
