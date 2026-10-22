"""Constants for the VA respiratory pipelines (cases, vaccinations)."""

import os

from airflow.sdk import Asset

from dags.common.core.constants import ASSET_SUFFIX, RUNTIME_ENVIRONMENT

POKE_INTERVAL_IN_MIN = 10
TIMEOUT_IN_DAYS = 8
SCHEDULE_OVERRIDE = os.getenv("VA_RESPIRATORY_ASSET_SCHEDULE", None)
# Continuous everywhere except local, where it's manual (set VA_RESPIRATORY_ASSET_SCHEDULE to override).
SCHEDULE = SCHEDULE_OVERRIDE or (None if RUNTIME_ENVIRONMENT == "local" else "@continuous")

# One pipeline, two independent sources: each source has its own DAGs,
# S3 prefix and versioned table va_respiratory_versioned.{source}, which cast-api
# serves as source va_respiratory_{source}.
PIPELINE_ID = "va_respiratory"
CASES = "cases"
VACCINATIONS = "vaccinations"
# source -> the VA portal file it ingests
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
# VA-enrollee crosswalk version (population column = VA county enrollees).

CROSSWALK_VERSION = "va"

# Case geos are county-derived (via va_catchment) and vaccine geos are state-derived
# va_catchment is the source grain and is published directly.
# msa and the rest are enrollee-weighted aggregations.
CASE_GEOS = ["va_catchment", "state", "msa", "hhs", "nation", "census_region", "census_division"]
VACCINE_GEOS = ["state", "hhs", "nation", "census_region", "census_division"]

# Raw pathogen/vaccine label
PATHOGENS = {"flu": "flu", "rsv": "rsv", "seasonal covid": "covid"}
VACCINES = {"flu": "flu", "rsv": "rsv", "covid": "covid"}

# Long Beach and New York Harbor own no catchment polygon: the shapefile hands each a copy of a
# neighbour's geometry, so the generator can't place them by spatial join. fips_va_facility instead
# gives each its own campus counties (Long Beach -> LA + Orange and New York Harbor -> Manhattan +
# Brooklyn), duplicated with whichever facilities already own them, so both publish at va_catchment
# grain and their cases add during aggregation.
# rate_and_ci.sql uses it to subtract their shared-county enrollees back out of the aggregate
# _geo_pop denominator. Lowercased to match the data.
COLOCATED_FACILITIES = (
    "long beach, ca hcs",
    "new york harbor hcs",
)

# Non-US vaccine facility codes to drop before aggregation.
DROP_STATE_CODES = ["ph", "other"]

# VA censors counts below 11 as '< 11'; they're imputed as 5, the midpoint of 0-10.
CENSORED_VALUE = 5

# --- staged window + smoothing ---
#
# Each raw VA file is one reference date, so a run stages a window of files and derives everything
# inside the run.
#
# Anchor X = the triggering file's reference date. Stage [X - WARMUP_DAYS, X + FORWARD_DAYS],
# publish [X - RESTATE_DAYS, X + FORWARD_DAYS]:
#
#   stage cumulative       X-9 ................ X ....... X+6
#   delta (needs t-1)          X-8 ............ X ....... X+6
#   guarded delta (needs t+1)  X-8 ....... X-1  X provisional
#   7dav (smoother trims 6)             X-1 ... X ....... X+6
#   publish (trim < X-1)                X-1 ... X ....... X+6
#
# FORWARD_DAYS exists so that revising an old date also repairs the later 7dav values that
# depend on its cumulative. RESTATE_DAYS exists because the deflation guard in temporal_derivatives.sql
# needs the NEXT day's delta to judge a day: the newest date's delta is provisional, and
# republishing X-1 is how the following run settles it.
SMOOTHING_WINDOW_DAYS = 7
SMOOTHING_MIN_REQUIRED = 5
SMOOTHED_SUFFIX = "_7dav"
DELTA_SUFFIX = "_delta"  # intermediate only, never published
RESTATE_DAYS = 1
# 6 smoother lead-in + 1 delta predecessor + 1 guard lag + RESTATE_DAYS
WARMUP_DAYS = SMOOTHING_WINDOW_DAYS + 1 + RESTATE_DAYS
FORWARD_DAYS = SMOOTHING_WINDOW_DAYS - 1
PUBLISH_WINDOW_DAYS = RESTATE_DAYS

# If True (default), publishes VA's raw cumulative snapshot, deflated reference dates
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
    "ci_lower": "DOUBLE PRECISION",
    "ci_upper": "DOUBLE PRECISION",
}
VERSIONING_SCHEMA = {
    "column_types": LONG_TABLE_COLUMN_TYPES,
    "primary_keys": LONG_TABLE_PRIMARY_KEYS,
    "value_columns": ["value", "ci_lower", "ci_upper"],
    "metadata_keys": ["signal", "fill_method", "geo_type", "geo_value"],
    "partition_values": None,
}
