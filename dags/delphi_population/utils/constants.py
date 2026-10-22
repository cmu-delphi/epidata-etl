"""Constants used by delphi_population."""

from census import Census

CENSUS_CONN_ID = "census_default"
DAG_ID = "population"
DATASET_IDS = [{"B01003_001E": "population"}]
KEY_COLUMNS = ("geo_type", "geo_value", "year")
# (dataset, geo short name, year) combos the ACS doesn't publish.
MISSING = [("population", "zip", 2010), ("population", "zip", 2009)]

POPULATION_COLUMNS = {
    "geo_type": "text",
    "geo_value": "text",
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

cen = Census("unusedKey")
YEARS = cen.acs5.years
