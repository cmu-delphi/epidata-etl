"""module used to hold constants used by delphi_nndss."""

from common.utils.constants import sql_to_pd_type_dict

COLUMNS_TO_RENAME = {
    "states": "reporting_area",
    "year": "current_mmwr_year",
    "week": "mmwr_week",
    "m1": "current_week",
    "m1_flag": "current_week_flag",
    "m2": "previous_52_week_max",
    "m2_flag": "previous_52_week_max_flag",
    "m3": "cumulative_ytd_current_mmwr_year",
    "m3_flag": "cumulative_ytd_current_mmwr_year_flag",
    "m4": "cumulative_ytd_previous_mmwr_year",
    "m4_flag": "cumulative_ytd_previous_mmwr_year_flag",
}

ALL_COLUMNS = {
    "reporting_area": "varchar(100)",
    "current_mmwr_year": "int4",
    "mmwr_week": "int4",
    "label": "varchar(200)",
    "current_week": "numeric",  # TODO find workaround for source 1.0 in the column that does not convert properly
    "current_week_flag": "varchar(10)",
    "previous_52_week_max": "numeric",  # TODO find workaround for source 1.0 in the column that does not convert properly
    "previous_52_week_max_flag": "varchar(54)",
    "cumulative_ytd_current_mmwr_year": "numeric",  # TODO find workaround for source 1.0 in the column that does not convert properly
    "cumulative_ytd_current_mmwr_year_flag": "varchar(10)",
    "cumulative_ytd_previous_mmwr_year": "numeric",  # TODO find workaround for source 1.0 in the column that does not convert properly
    "cumulative_ytd_previous_mmwr_year_flag": "varchar(10)",
    "location1": "varchar(100)",
    "location2": "varchar(100)",
    "sort_order": "bigint",
    "geocode": "text",
}

ALL_COLUMNS_PANDAS = {
    key: sql_to_pd_type_dict["varchar"] if "varchar" in value else sql_to_pd_type_dict[value]
    for key, value in ALL_COLUMNS.items()
}
