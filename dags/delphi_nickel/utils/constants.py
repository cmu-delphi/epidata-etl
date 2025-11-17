"""module used to hold constants used by nickel."""

import os

ASSET_NAME = "raw_nickel_asset"
PIPELINE_ID = "nickel"
AWS_CONN_ID = "aws_default"
AWS_S3_BUCKET = os.getenv("AWS_S3_BUCKET")
SOURCE_COLUMNS = {
    "state": "text",
    "county": "text",
    "zip": "text",
    "encountertype": "text",
    "reference_date": "date",
    "total_encounters": "float4",
    "flu1": "float4",
    "flu3": "float4",
    "rsv": "float4",
    "rsv3": "float4",
    "covid": "float4",
    "covid3": "float4",
}
PG_CONN_ID = "postgres_default"
