"""module used to hold constants used by delphi_nndss."""

from common.utils.constants import sql_to_pd_type_dict

ALL_COLUMNS = {
    "states": "varchar(54)",
    "year": "int4",
    "week": "int4",
    "label": "varchar(200)",
    "m1": "float",  # TODO find workaround for source 1.0 in the column that does not convert properly
    "m1_flag": "varchar(54)",
    "m2": "float",  # TODO find workaround for source 1.0 in the column that does not convert properly
    "m2_flag": "varchar(54)",
    "m3": "float",  # TODO find workaround for source 1.0 in the column that does not convert properly
    "m3_flag": "varchar(54)",
    "m4": "float",  # TODO find workaround for source 1.0 in the column that does not convert properly
    "m4_flag": "varchar(54)",
    "location1": "varchar(54)",
    "location2": "varchar(54)",
    "sort_order": "varchar(54)",
    "geocode": "text",
}

ALL_COLUMNS_PANDAS = {key: sql_to_pd_type_dict[value] for key, value in ALL_COLUMNS.items()}
