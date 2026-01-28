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
    "time_value": "date",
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
PROCESSED_DATA_COLUMNS = {**KEY_COLUMNS, **VALUE_COLUMNS}

## TODO temporary? should/could rename in source SQL script.
SOURCE_COLUMNS = {
    ("reference_date" if key == "time_value" else key): value for key, value in PROCESSED_DATA_COLUMNS.items()
}

# Not interested in
#   "OA" (Other Ambulatory Visit)
#   "IS" (Non-Acute Institutional Stay)
#   "OS" (Observational Stay)
#   "IC" (Institutional Professional Consult)
#   "OT" (Other)
ENCOUNTERTYPES_MAP = {
    "TH": "outpatient",  # Telehealth
    "ED": "outpatient",  # Emergency department
    "AV": "outpatient",  # Ambulatory Visit
    "IP": "inpatient",  # Inpatient Hospital Stay
}

SIGNAL_ENCOUNTERTYPE_COLUMNS = {
    "_".join((signal, suffix)): "_".join((REFERENCE_COL, suffix))
    for signal, sql_type in VALUE_COLUMNS.items()
    for suffix in set(ENCOUNTERTYPES_MAP.values())
}
