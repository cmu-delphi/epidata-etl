"""Constants for the VHA respiratory pipelines (cases, vaccinations)."""

import os

from airflow.sdk import Asset

from dags.common.core.constants import ASSET_SUFFIX, RUNTIME_ENVIRONMENT

POKE_INTERVAL_IN_MIN = 10
TIMEOUT_IN_DAYS = 8
SCHEDULE_OVERRIDE = os.getenv("VHA_RESPIRATORY_ASSET_SCHEDULE", None)
# Continuous everywhere except local, where it's manual (set VHA_RESPIRATORY_ASSET_SCHEDULE to override).
SCHEDULE = SCHEDULE_OVERRIDE or (None if RUNTIME_ENVIRONMENT == "local" else "@continuous")

# One pipeline, two independent sources: each source has its own DAGs,
# S3 prefix and versioned table vha_respiratory_versioned.{source}, which cast-api
# serves as source vha_respiratory_{source}. VHA, not VA, so the name can't be read as Virginia.
PIPELINE_ID = "vha_respiratory"
CASES = "cases"
VACCINATIONS = "vaccinations"
# source -> the VHA portal file it ingests
RAW_FILE_TYPES = {CASES: "SeasonalReviewCases", VACCINATIONS: "SeasonalReviewVaccines"}
S3_PREFIXES = {source: f"{PIPELINE_ID}_{source}" for source in RAW_FILE_TYPES}
ASSETS = {source: Asset(f"{PIPELINE_ID}_{source}_{ASSET_SUFFIX}") for source in RAW_FILE_TYPES}

LOOKBACK_DAYS = 60

# Dedup window: compare a candidate against the last N files of the same reference day.
N_DEDUP_FILES = 4

# Backfill bundles files uploaded within this many seconds of each other, replaying them as one
# issue for each distinct reference date.
BUNDLE_WINDOW_SECONDS = 300

# website info
BASE_URL = "https://www.accesstocare.va.gov"
REVIEW_PAGE_URL = f"{BASE_URL}/Healthcare/SeasonalDiseaseReview"
DOWNLOAD_URL = f"{BASE_URL}/DataFileDownloads?container=seasonal-review&filePath={{filename}}"


# --- pipeline (asset consumer) constants ---

LONG_TABLE_NAME = "long"
# VHA-enrollee crosswalk version (population column = VHA county enrollees).

CROSSWALK_VERSION = "vha"

# Case geos are county-derived (via vha_catchment) and vaccine geos are state-derived
# vha_catchment is the source grain and is published directly.
# msa and the rest are enrollee-weighted aggregations.
CASE_GEOS = ["vha_catchment", "state", "msa", "hhs", "nation", "census_region", "census_division"]
VACCINE_GEOS = ["state", "hhs", "nation", "census_region", "census_division"]

# Raw pathogen/vaccine label
PATHOGENS = {"flu": "flu", "rsv": "rsv", "seasonal covid": "covid"}
VACCINES = {"flu": "flu", "rsv": "rsv", "covid": "covid"}

# Long Beach and New York Harbor own no catchment polygon: the shapefile hands each a copy of a
# neighbour's geometry, so the generator can't place them by spatial join. fips_vha_facility instead
# gives each its own campus counties (Long Beach -> LA + Orange and New York Harbor -> Manhattan +
# Brooklyn), duplicated with whichever facilities already own them, so both publish at vha_catchment
# grain and their cases add during aggregation.
# rate_and_ci.sql uses it to subtract their shared-county enrollees back out of the aggregate
# _geo_pop denominator. Lowercased to match the data.
COLOCATED_FACILITIES = (
    "long beach, ca hcs",
    "new york harbor hcs",
)

# Non-US vaccine facility codes to drop before aggregation.
DROP_STATE_CODES = ["ph", "other"]

# VHA censors counts below 11 as '< 11'; they're imputed as 5, the midpoint of 0-10.
CENSORED_VALUE = 5

# --- staged window + smoothing ---
#
# Each raw VHA file is one reference date, so a run stages a window of files and derives everything
# inside the run.
#
# Anchor X = the triggering file's reference date. Cases stage [X - WARMUP_DAYS, X + FORWARD_DAYS],
# publish [X - RESTATE_DAYS, X + FORWARD_DAYS - 1]:
#
#   stage cumulative       X-9 ................ X ............ X+9
#   delta (needs t-1)          X-8 ............ X ............ X+9
#   guarded delta (needs t+1)  X-8 ....... X-1  X ....... X+8  X+9 provisional
#   7dav (6-day lead-in)                X-1 ... X ....... X+8
#   publish (trim < X-1)                X-1 ... X ....... X+8
#
# FORWARD_DAYS exists so that revising an old date also repairs the later 7dav values that depend on
# its cumulative: cum(X) feeds delta(X+1), the guard can fold that into X+2, and X+2 sits in the
# 7dav windows up to X+8, whose guard needs X+9. RESTATE_DAYS exists because the guard needs the
# NEXT day's delta to judge a day: the newest date's delta is provisional, and republishing X-1 is
# how the following run settles it.
#
# Vaccinations difference nothing, but their rates get the same one-day deflation guard on the
# cumulative, which judges X from X-1 and X+1. Revising X re-judges X-1..X+1, and X+1 needs X+2 as
# its lead; publish X-1..X+1.
SMOOTHING_WINDOW_DAYS = 7
SMOOTHING_MIN_REQUIRED = 5
RESTATE_DAYS = 1
WARMUP_DAYS = {
    CASES: SMOOTHING_WINDOW_DAYS + 1 + RESTATE_DAYS,  # 6 smoothing lead-in + 1 delta predecessor + 1 guard lag
    VACCINATIONS: 1 + RESTATE_DAYS,
}
# The last forward day is staged only as the guard's lead, so a run publishes up to anchor + FORWARD - 1.
FORWARD_DAYS = {CASES: SMOOTHING_WINDOW_DAYS + 2, VACCINATIONS: 2}
# Each rate signal's name, from its cumulative's; the rate input is named for it from derivation on.
RATE_SUFFIXES = {CASES: "_per_100k_7dav", VACCINATIONS: "_cumulative_per_100k"}

# If True (default), publishes VHA's raw cumulative snapshot, deflated reference dates
# included, exactly as served. If False, omits the rows where the deflation guard fired.
PUBLISH_DEFLATED_CUMULATIVE = True

# Output of normalize_cases.sql / normalize_vaccines.sql. fill_method is added later, by geomap.
NORMALIZED_TABLE_COLUMN_TYPES = {
    "signal": "VARCHAR(255)",
    "geo_type": "VARCHAR(255)",
    "geo_value": "VARCHAR(255)",
    "time_value": "DATE",
    "value": "DOUBLE PRECISION",
}

LONG_TABLE_PRIMARY_KEYS = ["signal", "geo_type", "geo_value", "fill_method", "time_value"]
# The long table is the normalized shape plus fill_method and the Wilson 90%
# CI bounds.
LONG_TABLE_COLUMN_TYPES = {
    **NORMALIZED_TABLE_COLUMN_TYPES,
    "fill_method": "VARCHAR(255)",
    "delphi_derived": "BOOLEAN NOT NULL",
    "ci_lower": "DOUBLE PRECISION",
    "ci_upper": "DOUBLE PRECISION",
}
VERSIONING_SCHEMA = {
    "column_types": LONG_TABLE_COLUMN_TYPES,
    "primary_keys": LONG_TABLE_PRIMARY_KEYS,
    "value_columns": ["value", "ci_lower", "ci_upper"],
    "metadata_keys": ["signal", "fill_method", "geo_type", "geo_value"],
    "attribute_columns": ["delphi_derived"],
    "partition_values": None,
}
