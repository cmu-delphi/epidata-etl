"""Constants for the RVDSS (Respiratory Virus Detection Surveillance System, Canada/PHAC) DAGs.

RVDSS publishes weekly respiratory-virus lab-testing counts/positivity for
Canada, via a dashboard maintained by the Public Health Agency of Canada
(PHAC). Column mappings and geo classification logic below are ported from
delphi-epidata's `src/acquisition/rvdss/{constants,utils}.py`, which remains
the canonical reference for what these mean and why.

Only the "current dashboard" era (live since ~June 2024) is replicated here
for ongoing ingestion -- see INDICATOR_ANALYSIS_SUMMARY.md for why historical
backfill instead bootstraps from delphi-epidata's own production API rather
than re-scraping PHAC's pre-2024 weekly HTML report pages.
"""

import os

from airflow.sdk import Asset

from dags.common.core.constants import ASSET_SUFFIX, RUNTIME_ENVIRONMENT

# How often the sensor polls for new data. RVDSS updates weekly (sometimes
# biweekly), so this can be relatively relaxed.
POKE_INTERVAL_IN_MIN = 30
TIMEOUT_IN_DAYS = 10
SCHEDULE_OVERRIDE = os.getenv("RVDSS_ASSET_SCHEDULE", None)
SCHEDULE = SCHEDULE_OVERRIDE or (None if RUNTIME_ENVIRONMENT == "local" else "@continuous")

PIPELINE_ID = "rvdss"
ASSET_NAME = f"{PIPELINE_ID}_{ASSET_SUFFIX}"
ASSET = Asset(ASSET_NAME)
RVDSS_PREFIX = "dashboard"

# The dashboard's data files live under this path.
BASE_URL = "https://health-infobase.canada.ca/src/data/respiratory-virus-detections"
UPDATE_DATE_URL = f"{BASE_URL}/RVD_UpdateDate.csv"
CURRENT_WEEK_TABLE_URL = f"{BASE_URL}/RVD_CurrentWeekTable.csv"

# Production Epidata API, used only by the backfill DAG to bootstrap
# pre-June-2024 history (see INDICATOR_ANALYSIS_SUMMARY.md).
PROD_API_URL = "https://api.delphi.cmu.edu/epidata/rvdss/"

# ============================================================================
# Raw column mapping (RVD_CurrentWeekTable.csv -> our signal names)
# ============================================================================
#
# RVD_CurrentWeekTable.csv, despite its name, contains every week of the
# current season (not just "this week"), one row per (week, ReportingLaboratory)
# -- ReportingLaboratory is a mix of nation/region/province names and, for
# Ontario and Quebec, individual public-health-lab names.
RAW_TO_SIGNAL = {
    "test_sarscov2": "sarscov2_tests",
    "pos_sarscov2": "sarscov2_positive_tests",
    "test_flu": "flu_tests",
    "pos_flu": "flu_positive_tests",
    "pos_flua_h1": "fluah1n1pdm09_positive_tests",
    "pos_flua_h3": "fluah3_positive_tests",
    "pos_flua_uns": "fluauns_positive_tests",
    "pos_flua": "flua_positive_tests",
    "pos_flub": "flub_positive_tests",
    "test_rsv": "rsv_tests",
    "pos_rsv": "rsv_positive_tests",
    "test_hpiv": "hpiv_tests",
    "pos_hpiv_1": "hpiv1_positive_tests",
    "pos_hpiv_2": "hpiv2_positive_tests",
    "pos_hpiv_3": "hpiv3_positive_tests",
    "pos_hpiv_4": "hpiv4_positive_tests",
    "pos_hpiv_untyp": "hpivother_positive_tests",
    "test_adv": "adv_tests",
    "pos_adv": "adv_positive_tests",
    "test_hmpv": "hmpv_tests",
    "pos_hmpv": "hmpv_positive_tests",
    "test_evrv": "evrv_tests",
    "pos_evrv": "evrv_positive_tests",
    "test_hcov": "hcov_tests",
    "pos_hcov": "hcov_positive_tests",
}

# Signals derived in SQL (not present as raw columns) -- see
# include/sql/rvdss/normalize_table.sql. `flua_tests`/`flub_tests` are always
# just copies of `flu_tests` (flu panels aren't split by subtype at the test
# level, only at the positive-result level); `hpiv_positive_tests` is the
# reported HPIV total if there is one, else the sum of the 5 HPIV subtype
# positive columns (NULL when all 5 are NULL); every `*_pct_positive` is
# `positive/tests*100`, guarded against divide-by-zero.
DERIVED_COPY_SIGNALS = {"flua_tests": "flu_tests", "flub_tests": "flu_tests"}
# The live dashboard has no HPIV total column. Backfill files carry
# production's `hpiv_positive_tests` here, because many pre-2024 reports gave a
# total without a subtype breakdown.
HPIV_TOTAL_RAW = "pos_hpiv"
HPIV_SUBTYPE_SIGNALS = [
    "hpiv1_positive_tests",
    "hpiv2_positive_tests",
    "hpiv3_positive_tests",
    "hpiv4_positive_tests",
    "hpivother_positive_tests",
]
PCT_POSITIVE_PAIRS = {
    "sarscov2_pct_positive": ("sarscov2_positive_tests", "sarscov2_tests"),
    "flu_pct_positive": ("flu_positive_tests", "flu_tests"),
    "flua_pct_positive": ("flua_positive_tests", "flu_tests"),
    "flub_pct_positive": ("flub_positive_tests", "flu_tests"),
    "rsv_pct_positive": ("rsv_positive_tests", "rsv_tests"),
    "hpiv_pct_positive": ("hpiv_positive_tests", "hpiv_tests"),
    "adv_pct_positive": ("adv_positive_tests", "adv_tests"),
    "hmpv_pct_positive": ("hmpv_positive_tests", "hmpv_tests"),
    "evrv_pct_positive": ("evrv_positive_tests", "evrv_tests"),
    "hcov_pct_positive": ("hcov_positive_tests", "hcov_tests"),
}

# Every signal we store, in a stable order (matches delphi-epidata's `rvdss`
# DDL, minus the `year` column, which is fully derivable from `time_value`).
EXPECTED_SIGNALS = (
    list(RAW_TO_SIGNAL.values())
    + list(DERIVED_COPY_SIGNALS.keys())
    + ["hpiv_positive_tests"]
    + list(PCT_POSITIVE_PAIRS.keys())
)

# ============================================================================
# Geography
# ============================================================================
#
# `ReportingLaboratory` values are classified nation/region/province/lab by
# membership below (ported from delphi-epidata's GEOS/REGIONS/NATION/PROVINCES).
# British Columbia, Ontario, and Quebec are simultaneously their own region
# and their own province -- the source reports them once; we duplicate that
# row under both geo_types (see normalize_table.sql), matching
# delphi-epidata's `duplicate_provincial_detections`.
NATION_NAMES = ("canada", "can", "ca")
# True multi-province aggregate regions (as opposed to BC/ON/QC, which are
# their own region AND their own province).
AGGREGATE_REGION_NAMES = ("atlantic", "prairies", "territories")
PROVINCE_NAME_TO_ABBR = {
    "newfoundland and labrador": "nl",
    "newfoundland": "nl",
    "prince edward island": "pe",
    "nova scotia": "ns",
    "new brunswick": "nb",
    "quebec": "qc",
    "québec": "qc",
    "ontario": "on",
    "manitoba": "mb",
    "saskatchewan": "sk",
    "alberta": "ab",
    "british columbia": "bc",
    "yukon": "yt",
    "northwest territories": "nt",
    "nunavut": "nu",
}
# Provinces that also serve as their own region (see above).
DUAL_PROVINCE_REGION_ABBRS = ("bc", "on", "qc")

# One canonical full name per province abbreviation -- the inverse of
# PROVINCE_NAME_TO_ABBR (which maps >1 spelling to some abbreviations),
# used only by the backfill DAG to reconstruct a `ReportingLaboratory`-shaped
# value from production-API rows (see rvdss_client.reconstruct_raw_row).
ABBR_TO_PROVINCE_NAME = {
    "nl": "Newfoundland and Labrador",
    "pe": "Prince Edward Island",
    "ns": "Nova Scotia",
    "nb": "New Brunswick",
    "qc": "Quebec",
    "on": "Ontario",
    "mb": "Manitoba",
    "sk": "Saskatchewan",
    "ab": "Alberta",
    "bc": "British Columbia",
    "yt": "Yukon",
    "nt": "Northwest Territories",
    "nu": "Nunavut",
}
NATION_ABBR_TO_NAME = {"ca": "Canada"}

# ============================================================================
# Table schemas
# ============================================================================

# Raw load-table columns (straight from RVD_CurrentWeekTable.csv's header).
# `date`/`week`/`weekorder` are dropped after normalize (time_value derived
# from `date`; `week`/`weekorder` are redundant with `time_value`).
# HPIV_TOTAL_RAW is only present in backfill files.
CSV_COLUMNS = {
    "week": "TEXT",
    "weekorder": "TEXT",
    "date": "TEXT",
    "ReportingLaboratory": "TEXT",
    **{col: "DOUBLE PRECISION" for col in RAW_TO_SIGNAL},
    HPIV_TOTAL_RAW: "DOUBLE PRECISION",
}

LONG_TABLE_PRIMARY_KEYS = {
    "signal": "TEXT",
    "geo_type": "TEXT",
    "geo_value": "TEXT",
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
    "metadata_keys": ["signal", "fill_method", "geo_type", "geo_value"],
    "attribute_columns": ["delphi_derived"],
    "partition_values": None,
}

# Ignore these files during backfill. These can either be temporary or permanent
# workarounds. Try to annotate a quick reason why files are ignored.
IGNORED_FILES = set()
