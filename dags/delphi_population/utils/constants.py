"""module used to hold constants used by delphi_nssp."""

from census import Census

CENSUS_CONN_ID = "census_default"
# unique-ish per dag (some may share constants)
DAG_ID = "population"
DATASET_IDS = [{"B01003_001E": "population"}]
DB_SCHEMA = "geomap"
KEY_COLUMNS = ("geo_type", "geo_value", "year")
# tuples of dataset+geo+year that aren't present in the census; these are by names in the table, not the API
MISSING = [("population", "zip", 2010), ("population", "zip", 2009)]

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

cen = Census("unusedKey")
# for debugging purposes; some earlier years have different formats
# YEARS = (2023, 2022, 2015)
YEARS = cen.acs5.years
