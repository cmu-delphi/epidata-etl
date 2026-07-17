"""module used to hold constants used by delphi_sleepcycle."""

import os

from airflow.sdk import Asset

from dags.common.core.constants import ASSET_SUFFIX

# If True, will pull from API.
POKE_INTERVAL_IN_MIN = 10
TIMEOUT_IN_HOURS = 24

RUNTIME_ENVIRONMENT = os.getenv("RUNTIME_ENVIRONMENT", "local")
SCHEDULE_OVERRIDE = os.getenv("SLEEP_CYCLE_ASSET_SCHEDULE", None)
# Continuous everywhere except local, where it's manual (set SCHEDULE_OVERRIDE to change).
SCHEDULE = SCHEDULE_OVERRIDE or (None if RUNTIME_ENVIRONMENT == "local" else "@continuous")


PIPELINE_ID = "sleepcycle"
ASSET_NAME = f"{PIPELINE_ID}_{ASSET_SUFFIX}"
ASSET = Asset(ASSET_NAME)

# BigQuery source location for SLEEP_CYCLE.
BIGQUERY_PROJECT = "sleeplabels"
BIGQUERY_DATASET = "cmu_delphi"
# Table we pull the data from. Historically this was `delphi_cmu_county_daily`.
DATA_TABLE = "county_daily"
# Table whose `modified` timestamp we poll as a freshness signal. Same as
# DATA_TABLE now; historically this was `delphi_cmu_county_daily`.
FRESHNESS_TABLE = "county_daily"

# Rolling lookback for the BigQuery pull. The source is partitioned on `date`
# (DAY), so this filter prunes partitions rather than scanning the full ~3M-row
# table. Provisional at 6 months -- revisit once we understand how far back
# revisions actually reach (see PLAN.md).
BIGQUERY_LOOKBACK_MONTHS = 6

CROSSWALK_VERSION = 20251017
LONG_TABLE_NAME = "long"

# --- raw CSV schema (asset does `SELECT *`, so columns == county_daily) ----
# date Date, county_geoid String, county_name String, user_count Int,
# total_coughs Float, total_session_hours Float, avg_cough Float,
# avg_median_respiratory_rate Float, avg_median_respiratory_rate_deviation Float,
# pct_cough_2_plus Float (PERCENT, 0-100). Verified 2026-06-08 (see PLAN.md).
DATE_COLUMN_NAME = "date"
GEO_COLUMN_NAME = "county_geoid"  # 5-digit county FIPS, e.g. 27127
SAMPLE_SIZE_COLUMN = "user_count"  # denominator n for the DP Laplace scale

# Every value column we *could* expand to long format (measure == column name).
ALL_MEASURES = [
    "avg_cough",
    "pct_cough_2_plus",
    "avg_median_respiratory_rate",
    "avg_median_respiratory_rate_deviation",
]
# pct_cough_2_plus is the first release target: a genuine count proportion (so the
# DP count back-out is valid), unlike avg_cough (an unbounded average). Measure
# slugs are frozen on release (part of the DP canonical key) -- never rename in
# place.
ACTIVE_MEASURES = ["pct_cough_2_plus"]

# Measures stored as a [0, 100] percentage in the source. normalize scales these
# to a [0, 1] proportion (value / 100) before backing out the count (value*n), so
# the recovered numerator is the true count. Feeding a percentage straight in
# would make the count -- and so every downstream noise/aggregation -- 100x off.
PERCENTAGE_MEASURES = {"pct_cough_2_plus"}

# --- count-space pipeline -------------------------------------------------
# This pipeline stays in *count* space (numerator counts + denominators) from
# normalize through geo-aggregation and smoothing, only dividing back to a
# percent in the final post-processing step. Counts are additive, so geo-agg and
# smoothing are exact linear sums that commute; the DP noise lands on the
# numerator (the thing with L1 sensitivity); and the single non-linear step
# (clip to [0,100]) happens last, where it can't bias an aggregate. See
# docs/README.md "Count-space pipeline" for the rationale.
#
# The denominator travels as its *own measure row* in the long table (not a
# column), so geo-agg and smoothing treat it like any other additive count and
# the geomap/smoothing SQL stays measure-agnostic (no two-column variants). The
# only place numerator and denominator are paired is the final divide. Decision
# recorded in docs; revisit if a measure needs a denominator a sibling doesn't.
DENOMINATOR_MEASURE = "user_count"  # denominator measure slug; value == user_count

# Numerator measure -> its denominator measure. The post-process divide joins on
# this; >=2 numerators may share one denominator (the denominator row is stored
# once per (geo, time), not per numerator).
MEASURE_DENOMINATORS = {"pct_cough_2_plus": DENOMINATOR_MEASURE}

# 7-day smoothing of the count signals (in addition to the raw signals). Smoothing
# is post-processing on already-noised counts -- no extra privacy budget. Applied
# to numerator AND denominator counts alike; the ratio of the smoothed counts is
# the denominator-weighted pooled rate. SMOOTHED_SUFFIX is appended to the signal
# name.
SMOOTHING_WINDOW_DAYS = 7
SMOOTHING_MIN_REQUIRED = 4  # need >=4 of 7 days present to report a smoothed value
SMOOTHED_SUFFIX = "_7dav"

# --- geo resolution -------------------------------------------------------
# County is present in the source (county_geoid); every other geo is a direct
# county-> crosswalk join (the crosswalk carries county as a from_type for all
# of them, so there's no need to hop through state first). In count space this
# is a plain SUM of the county numerator and denominator counts (the
# population crosswalk weight is 1 for nested county->X), and
# SUM(num)/SUM(denom) IS the X-level user_count-weighted rate. County->X
# aggregation of already-noised counts is post-processing (no extra budget)
# and averages the noise down.
#
# county, msa, and hrr are small enough to be individually identifying, so
# they're computed here (for internal QA / future use) but withheld from
# publication -- see CENSORED_GEOS and its use in postprocess_to_percent.sql.
# The remaining geos are released relying on DP noise alone.
CENSORED_GEOS = ["county", "msa", "hrr"]
UNCENSORED_GEOS = ["state", "hhs", "census_region", "census_division", "nation"]
GEOS = CENSORED_GEOS + UNCENSORED_GEOS
EXTRACT_ONLY_GEOS = ["county"]

# --- long table (post geomap) --------------------------------------------
LONG_TABLE_PRIMARY_KEYS = ["signal", "geo_type", "geo_value", "fill_method", "time_value"]
LONG_TABLE_COLUMN_TYPES = {
    "signal": "TEXT",  # the measure slug
    "geo_type": "TEXT",
    "geo_value": "TEXT",
    "fill_method": "TEXT",
    "time_value": "DATE",
    "value": "DOUBLE PRECISION",
    # Wald stderr of the percent, with the DP noise variance folded in (see
    # postprocess_to_percent.sql). NOTE: acquisition currently exports `NULL AS
    # se` (shared acq_operator); stderr reaches the long/versioning tables only.
    "stderr": "DOUBLE PRECISION",
}

VERSIONING_SCHEMA = {
    "column_types": LONG_TABLE_COLUMN_TYPES,
    "primary_keys": LONG_TABLE_PRIMARY_KEYS,
    "value_columns": ["value", "stderr"],
    "metadata_keys": ["signal", "fill_method", "geo_type", "geo_value"],
    # Partition is disabled for now (matches NHSN).
    "partition_values": None,
}

# --- differential privacy -------------------------------------------------
# Measure slug -> epsilon; only measures listed here get noised, others pass
# through. A safe epsilon is ~1; the prototype used 4 for a 1-day county
# release. See dp_noise.py / docs/DIFFERENTIAL_PRIVACY.md.
#
# pct_cough_2_plus is a genuine count proportion (# users with >=2 coughs /
# user_count). normalize backs out that numerator count (PERCENTAGE_MEASURES
# scaling + *user_count), and dp_noise adds Laplace noise to the count directly
# (count sensitivity Δ=1: one person contributes at most one user-day per daily
# county count).
# avg_cough is intentionally NOT noised here: it is an unbounded average (max
# ~338), so its numerator is a *sum* whose sensitivity is the per-user range, not
# 1 -- its DP model must be revisited before it can be released.
#
# Changing an epsilon here after a release REQUIRES bumping RELEASE_NUM in
# dp_noise.py (a new release epoch): otherwise the old and new noised releases
# reuse the same draw `u` at two different scales, and an attacker can combine
# them to recover the exact underlying count.
DP_NOISE_MEASURES: dict[str, float] = {
    "pct_cough_2_plus": 1.0,
}
DP_SECRET_KEY_ENV = "SLEEPCYCLE_DP_SECRET_KEY"

IGNORED_FILES = set()
