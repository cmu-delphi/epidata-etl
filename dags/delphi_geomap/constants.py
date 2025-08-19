"""Constants for the GeoCrosswalk DAG."""

import os
from dataclasses import dataclass, field

from dotenv import load_dotenv

load_dotenv()  # To get the AIRFLOW_HOME environment variable.


@dataclass
class GeoCrosswalkConstants:
    """Constants for the GeoCrosswalk DAG."""

    AIRFLOW_HOME: str = os.environ["AIRFLOW_HOME"]
    BASE_SQL_PATH: str = f"{AIRFLOW_HOME}/include/sql"
    SQL_DIR: str = f"{BASE_SQL_PATH}/geo_crosswalk_manager"
    DAG_ID: str = "geomap"

    # Use default factory
    RAW_LOAD_SCHEMA_DB: dict[str, str] = field(default_factory=dict)

    def __post_init__(self):
        # Should match include/sql/geo_crosswalk_manager/geo_crosswalk_manager_init.sql
        # for the schema of the crosswalk_raw table.
        self.RAW_LOAD_SCHEMA_DB = {
            # Geographic identifiers
            "county": "text",
            "zip": "text",
            "state_abbr": "text",
            "state_name": "text",
            "state_num": "text",
            # Metropolitan areas
            "cbsa": "text",
            "cbsa_type": "text",
            # Health regions
            "hrr": "text",
            "hsa": "text",
            "hhs": "text",
            # National
            "nation": "text",
            # Additional info
            "county_name": "text",
            "zip_name": "text",
            "cbsa_name": "text",
            "hsa_name": "text",
            "hrr_name": "text",
            # Population
            "population": "bigint",
        }
