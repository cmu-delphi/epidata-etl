"""module used to hold constants used by delphi_nndss."""

import os

POKE_INTERVAL_IN_MIN = 10
# Schedule override based on environment
RUNTIME_ENVIRONMENT = os.getenv("RUNTIME_ENVIRONMENT", "local")
SCHEDULE_OVERRIDE = os.getenv("NNDSS_ASSET_SCHEDULE", None)
match RUNTIME_ENVIRONMENT:
    case "production" | "staging":
        # We generally want production and staging to run either continuously or
        # at some regular schedule.
        SCHEDULE = SCHEDULE_OVERRIDE or "@continuous"
    case "development" | "local" | _:
        # In development, we want to run only on manual runs, so we set the schedule to a single date.
        # In local, just modify this variable to get the desired schedule.
        SCHEDULE = SCHEDULE_OVERRIDE or None

PIPELINE_ID = "nndss"
SOCRATA_PREFIX = "socrata"
VALID_PREFIXES = [SOCRATA_PREFIX]
DATASET_MAPPING = {SOCRATA_PREFIX: "x9gk-5huc"}
ASSET_NAME = "nndss_raw_asset"

LONG_TABLE_NAME = "long"
CROSSWALK_VERSION = 20251017

LONG_TABLE_PRIMARY_KEYS = ["signal", "geo_type", "geo_value", "fill_method", "time_value"]

# Geo resolutions to process
# TODO: Implement aggregating to nation later.
# GEOS = os.getenv("NNDSS_GEOS", "nation,state,hhs").split(",")
# EXTRACT_ONLY_GEOS = ["nation"]
GEOS = os.getenv("NNDSS_GEOS", "state,hhs").split(",")
EXTRACT_ONLY_GEOS = []

# Column definitions: (socrata_name, postgres_type, final_name)
# Only including columns we actually use
COLUMNS = [
    ("states", "text", "reporting_area"),
    ("label", "text", "signal"),
    ("m1", "numeric", "cases"),
    ("m1_flag", "text", "cases_flag"),
]

# Locations to exclude (no geo data available or regional aggregates)
EXCLUDED_LOCATIONS = [
    "american samoa",
    "commonwealth of northern mariana islands",
    "guam",
    "puerto rico",
    "virgin islands",
    "new york city",
    "u.s. virgin islands",
    "northern mariana islands",
]
