"""Constants for the FluView (ILINet / WHO-NREVSS) S3 -> Postgres pipeline.

Design decisions live in ``dags/delphi_fluview/RESEARCH.md`` and the official
spec ``INDICATOR_ANALYSIS_SUMMARY.md``. Key ones the code below encodes:

- One long table ``fluview_versioned.main`` with the vanilla cast-api base shape
  ``(signal, geo_type, geo_value, fill_method, time_value, value)`` + report_time.
- Everything is folded into the ``signal`` name (Option A, RESEARCH §10): flu
  type/subtype and ILINet age buckets are part of the signal string, so there are
  no extra key columns.
- Three CDC sheets (ILINet, clinical labs, public-health labs) become rows keyed
  by ``signal``. The public sheet's *state* tier is seasonal (SEASON_DESCRIPTION)
  while every other tier/sheet is weekly (YEAR, WEEK) -- RESEARCH §2/§11.
"""

from airflow.sdk import Asset

PIPELINE_ID = "fluview"

# The asset DAG (fluview_asset.py) emits one asset per sheet, each carrying
# ``{"s3_keys": [<one key per geo tier>], "issue": <epiweek int>}``.
ILINET_ASSET = Asset("fluview/ilinet")
CLINICAL_ASSET = Asset("fluview/clinical")
PUBLIC_ASSET = Asset("fluview/public")

# Substring identifying the state-tier S3 key. The public-labs state tier is
# seasonal (different columns), so it is pulled/normalized separately.
STATE_TIER_MARKER = "_sta_"

# --------------------------------------------------------------------------- #
# Raw-table column names (safe snake_case) in CDC column order.
#
# The pull step rewrites the CDC header (which has spaces / % / parens that are
# not valid Postgres identifiers) to these names before COPY, so normalize SQL
# can reference clean columns. Order MUST match the live CDC header
# (verified 2026-07, issue 202629 -- RESEARCH §11).
# --------------------------------------------------------------------------- #

# ILINet.csv
ILINET_COLUMNS = [
    "region_type",
    "region",
    "year",
    "week",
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
CLINICAL_COLUMNS = [
    "region_type",
    "region",
    "year",
    "week",
    "total_specimens",
    "total_a",
    "total_b",
    "pct_positive",
    "pct_a",
    "pct_b",
]

# ICL_NREVSS_Public_Health_Labs.csv -- nat / hhs / cen (WEEKLY)
PUBLIC_WEEKLY_COLUMNS = [
    "region_type",
    "region",
    "year",
    "week",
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

# ICL_NREVSS_Public_Health_Labs.csv -- state (SEASONAL): one SEASON_DESCRIPTION
# column replaces YEAR + WEEK, so one fewer column than the weekly form.
PUBLIC_SEASONAL_COLUMNS = [
    "region_type",
    "region",
    "season",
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
# published ``signal`` name. ``where_extra`` is an optional SQL predicate added
# to that signal's INSERT (used to drop state-level weighted ILI per the spec:
# state values aren't comparable, so we don't publish or fall back to unweighted).
# --------------------------------------------------------------------------- #

ILINET_SIGNALS = {
    # % weighted ILI is systematically suppressed at the state level and the
    # spec says state values aren't comparable -- drop them rather than fall back.
    "pct_weighted_ili": {"signal": "wili", "where_extra": "geo_type <> 'state'"},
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

CLINICAL_SIGNALS = {
    "total_specimens": {"signal": "clinical_total_specimens"},
    "total_a": {"signal": "clinical_positive_a"},
    "total_b": {"signal": "clinical_positive_b"},
    "pct_positive": {"signal": "clinical_pct_positive"},
    "pct_a": {"signal": "clinical_pct_positive_a"},
    "pct_b": {"signal": "clinical_pct_positive_b"},
}

# Shared by both the weekly and seasonal public tables (same value columns).
PUBLIC_SIGNALS = {
    "total_specimens": {"signal": "public_total_specimens"},
    "a_h1n1_2009": {"signal": "public_positive_a_h1n1_2009"},
    "a_h3": {"signal": "public_positive_a_h3"},
    "a_h5": {"signal": "public_positive_a_h5"},  # new since the old pipeline
    "a_no_subtype": {"signal": "public_positive_a_no_subtype"},
    "h3n2v": {"signal": "public_positive_a_h3n2v"},
    "b": {"signal": "public_positive_b"},
    "b_vic": {"signal": "public_positive_b_vic"},
    "b_yam": {"signal": "public_positive_b_yam"},
}

# --------------------------------------------------------------------------- #
# Long table + versioning schema (identical shape to nrevss).
# --------------------------------------------------------------------------- #
LONG_TABLE_PRIMARY_KEYS = {
    "signal": "TEXT",
    "geo_type": "TEXT",
    "geo_value": "TEXT",
    "fill_method": "TEXT",
    "time_value": "TIMESTAMP",
}
LONG_TABLE_COLUMNS = {
    **LONG_TABLE_PRIMARY_KEYS,
    "value": "DOUBLE PRECISION",
}

# --------------------------------------------------------------------------- #
# New York reconstruction.
#
# CDC never emits a full New York row: it reports "New York" (== NY *excluding*
# NYC, mapped to 'nys') and "New York City" ('nyc') separately. The old epidata
# pipeline synthesized a combined 'ny' from the two. We do the same:
#   - count signals  -> straight sum of the nyc + nys values;
#   - rate signals   -> recomputed as a pooled ratio from the summed
#                       numerator/denominator (NOT an average of the two rates).
# wILI is excluded (it isn't published at state level at all).
#
# Both parts must be present for a given (signal, week) or that ny cell is
# skipped -- a partial sum would understate the state.
NY_RATE_SIGNALS = {
    # signal -> pooled ratio: scale * SUM(numerators) / SUM(denominator)
    "ili": {"numerators": ["num_ili"], "denominator": "num_patients", "scale": 100},
    "clinical_pct_positive": {
        "numerators": ["clinical_positive_a", "clinical_positive_b"],
        "denominator": "clinical_total_specimens",
        "scale": 100,
    },
    "clinical_pct_positive_a": {
        "numerators": ["clinical_positive_a"],
        "denominator": "clinical_total_specimens",
        "scale": 100,
    },
    "clinical_pct_positive_b": {
        "numerators": ["clinical_positive_b"],
        "denominator": "clinical_total_specimens",
        "scale": 100,
    },
}

# Every state-level signal that is a count (additive) -> straight-summed for ny.
_ALL_STATE_SIGNALS = [
    spec["signal"]
    for signal_map in (ILINET_SIGNALS, CLINICAL_SIGNALS, PUBLIC_SIGNALS)
    for spec in signal_map.values()
]
_NON_SUMMABLE = set(NY_RATE_SIGNALS) | {"wili"}
NY_SUM_SIGNALS = [s for s in _ALL_STATE_SIGNALS if s not in _NON_SUMMABLE]

# fill_method marking the reconstructed geo (nyc/nys keep 'source'). Follows the
# project convention of flagging derived rows via fill_method (cf. nssp geomap).
NY_FILL_METHOD = "nyc_plus_nys"

VERSIONING_SCHEMA = {
    "column_types": LONG_TABLE_COLUMNS,
    "primary_keys": list(LONG_TABLE_PRIMARY_KEYS.keys()),
    "value_columns": ["value"],
    # No extra key columns (Option A), so the base key set is the metadata key set.
    "metadata_keys": ["signal", "fill_method", "geo_type", "geo_value"],
    "partition_values": None,
}
