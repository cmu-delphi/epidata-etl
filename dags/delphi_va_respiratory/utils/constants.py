"""module used to hold constants used by delphi_pophive."""

import os

PIPELINE_ID = "va_respiratory"
ASSET_NAME = "va_respiratory_raw_asset"

# website info
url = "https://www.accesstocare.va.gov/Healthcare/%C3%85SeasonalDiseaseReview"

# connection ids
PG_CONN_ID = "postgres_default"
AWS_CONN_ID = "aws_default"
AWS_S3_BUCKET = os.getenv("AWS_S3_BUCKET", "localdev")

RAW_FILE_TYPE_MAPPING = {"cases": "SeasonalReviewCases", "vaccines": "SeasonalReviewVaccines"}
