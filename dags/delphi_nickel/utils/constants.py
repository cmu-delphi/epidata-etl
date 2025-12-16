"""module used to hold constants used by nickel."""

import os

TIMETYPE = "day"

ASSET_NAME = "raw_nickel_asset"
PIPELINE_ID = "nickel"
AWS_CONN_ID = "aws_default"
AWS_S3_BUCKET = os.getenv("AWS_S3_BUCKET")

RAW_LOCATION_COLUMNS = {
    "state": "text",
    "county": "text",
    "zip": "text",
}
VALUE_COLUMNS = {
    "total_encounters": "float4",
    "flu1": "float4",
    "flu3": "float4",
    "rsv": "float4",
    "rsv3": "float4",
    "covid": "float4",
    "covid3": "float4",
}
SOURCE_COLUMNS = {
    **RAW_LOCATION_COLUMNS,
    "encountertype": "text",
    "reference_date": "date",
    **VALUE_COLUMNS
}
PG_CONN_ID = "postgres_default"

# Not interested in "OA", "IS", "OS", "IC", "OT"
ENCOUNTERTYPES_MAP = {
    "TH": "outpatient",
    "ED": "outpatient",
    "AV": "outpatient",
    "IP": "inpatient",
}
