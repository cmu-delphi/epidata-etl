"""module used to hold constants used by delphi_va_respiratory."""

import os

from airflow.sdk import Asset

from dags.common.core.constants import ASSET_SUFFIX, RUNTIME_ENVIRONMENT

POKE_INTERVAL_IN_MIN = 10
TIMEOUT_IN_DAYS = 8
SCHEDULE_OVERRIDE = os.getenv("VA_RESPIRATORY_ASSET_SCHEDULE", None)
# Continuous everywhere except local, where it's manual (set SCHEDULE_OVERRIDE to change).
SCHEDULE = SCHEDULE_OVERRIDE or (None if RUNTIME_ENVIRONMENT == "local" else "@continuous")


PIPELINE_ID = "va_respiratory"
ASSET_NAME = f"{PIPELINE_ID}_{ASSET_SUFFIX}"
ASSET = Asset(ASSET_NAME)


# website info
url = "https://www.accesstocare.va.gov/Healthcare/%C3%85SeasonalDiseaseReview"

HTTP_CONN_ID = "va_respiratory_default"
RAW_FILE_TYPE_MAPPING = {"cases": "SeasonalReviewCases", "vaccines": "SeasonalReviewVaccines"}
LOOKBACK_DAYS = 60

# Dedup window: compare a candidate against the last N files of the SAME reference day
N_DEDUP_FILES = 4
