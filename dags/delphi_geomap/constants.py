"""Constants for the GeoCrosswalk DAG."""

from dataclasses import dataclass, field

from dotenv import load_dotenv

load_dotenv()  # To get the AIRFLOW_HOME environment variable.


@dataclass
class GeoCrosswalkConstants:
    """Constants for the GeoCrosswalk DAG."""

    # Use default factory
    RAW_LOAD_SCHEMA_DB: dict[str, str] = field(default_factory=dict)

    def __post_init__(self):
        # Should match include/sql/geo_crosswalk_manager/geo_crosswalk_manager_init.sql
        # for the schema of the crosswalk_raw table.
        # NOTE: the order of the column needs to match the crosswalk parquet file
        self.RAW_LOAD_SCHEMA_DB = {
            # Geographic identifiers
            "county": "text",
            "zip": "text",
            "state": "text",
            "state_name": "text",
            "state_num": "text",
            # Metropolitan areas
            "msa": "text",
            # Health regions
            "hrr": "text",
            "hsa_dha": "text",
            "hsa_nci": "text",
            "hhs": "text",
            # National
            "nation": "text",
            # Additional info
            "county_name": "text",
            "zip_name": "text",
            "msa_name": "text",
            "hsa_dha_name": "text",
            "hsa_nci_name": "text",
            "hrr_name": "text",
            # Population
            "population": "bigint",
        }
