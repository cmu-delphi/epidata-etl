"""module used to hold constants used by delphi_nndss."""

ALL_SOCRATA_COLUMNS = {
    "states": "varchar(100)",
    "year": "int4",
    "week": "int4",
    "label": "varchar(200)",
    "m1": "numeric",  # TODO find workaround for source 1.0 in the column that does not convert properly
    "m1_flag": "varchar(10)",
    "m2": "numeric",  # TODO find workaround for source 1.0 in the column that does not convert properly
    "m2_flag": "varchar(54)",
    "m3": "numeric",  # TODO find workaround for source 1.0 in the column that does not convert properly
    "m3_flag": "varchar(10)",
    "m4": "numeric",  # TODO find workaround for source 1.0 in the column that does not convert properly
    "m4_flag": "varchar(10)",
    "location1": "varchar(100)",
    "location2": "varchar(100)",
    "sort_order": "bigint",
    "geocode": "text",
}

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

ALL_SQL_COLUMNS = {
    COLUMNS_TO_RENAME.get(column, column): column_type for column, column_type in ALL_SOCRATA_COLUMNS.items()
}
