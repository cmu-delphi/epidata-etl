"""module used to hold constants used by delphi_nssp."""

from census import Census

POPULATION_COLUMNS = {
    "geo_type": "varchar(10)",
    "geo_value": "varchar(10)",
    "year": "int4",
    "population": "float",
}

GEOS = [
    ["us", "nation"],
    ["region", "hhs"],
    ["state", "state"],
    ["metropolitan statistical area/micropolitan statistical area", "msa"],
    ["county", "county"],
    ["zip code tabulation area", "zip"],
]

DATASET_IDS = [{"B01003_001E": "population"}]

KEY_COLUMNS = ("geo_type", "geo_value", "year")

cen = Census("unusedKey")
# for debugging purposes; some earlier years have different formats
# YEARS = (2023, 2022, 2015)
YEARS = cen.acs5.years
