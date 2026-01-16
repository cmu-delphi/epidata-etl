"""module used to hold constants used by nickel."""

import os

TIMETYPE = "day"

ASSET_NAME = "raw_nickel_asset"
PIPELINE_ID = "nickel"
AWS_CONN_ID = "aws_default"
AWS_S3_BUCKET = os.getenv("AWS_S3_BUCKET")
PG_CONN_ID = "postgres_default"

RAW_LOCATION_COLUMNS = {
    "state": "text",
    "county": "text",
    "zip": "text",
}
KEY_COLUMNS = {
    **RAW_LOCATION_COLUMNS,
    "encountertype": "text",
    "reference_date": "date",
}
REFERENCE_COL = "total_encounters"
VALUE_COLUMNS = {
    REFERENCE_COL: "float4",
    "flu1": "float4",
    "flu3": "float4",
    "rsv": "float4",
    "rsv3": "float4",
    "covid": "float4",
    "covid3": "float4",
}
SOURCE_COLUMNS = {
    **KEY_COLUMNS,
    **VALUE_COLUMNS
}

# Not interested in "OA", "IS", "OS", "IC", "OT"
ENCOUNTERTYPES_MAP = {
    "TH": "outpatient",
    "ED": "outpatient",
    "AV": "outpatient",
    "IP": "inpatient",
}

SIGNAL_ENCOUNTERTYPE_COLUMNS = {
    "_".join((signal, suffix)): sql_type for signal, sql_type in VALUE_COLUMNS.items() for suffix in set(CONST.ENCOUNTERTYPES_MAP.values())
}
