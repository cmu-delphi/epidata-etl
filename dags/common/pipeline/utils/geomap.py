"""Basically the GeomapOperator logic, but as a function."""

from pathlib import Path
from typing import Literal, get_args

from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi

LIT_GEO_TYPES = Literal[
    "county",
    "zip",
    "state",
    "state_num",
    "state_name",
    "msa",
    "hrr",
    "hsa_dha",
    "hsa_nci",
    "hhs",
    "county_name",
    "zip_name",
    "msa_name",
    "hsa_dha_name",
    "hsa_nci_name",
    "hrr_name",
    "nation",
]
geo_types = get_args(LIT_GEO_TYPES)


def run_geomap(
    pg_hook: PostgresHookDelphi,
    context: dict,
    source: str,
    rate_like: bool,
    missing_fill_ave: bool,
    from_table_name: str,
    to_table_name: str,
    from_code: str,
    to_code: str,
    data_col: str,
    group_by_cols: list[str],
    crosswalk_version_id: int,
    filter_conditions: str = "TRUE",
    from_geo_col: str = "geo_value",
    crosswalk_table_name: str = "geomap.crosswalk_data",
) -> None:
    """Execute geomapping SQL - replicates GeomapOperator's core interface.

    Parameters
    ----------
    source: str
        data source name used to specify the data schema
    rate_like: bool
        Are the numerical values in this data to be treated like rates or
        counts? Rate-like data is normalized data, like data scaled by
        population or percent data like NSSP or fractions of maximum value as in
        wastewater. This is in contrast to count-like data, which is not scaled,
        e.g. case counts.
    missing_fill_average: bool
        When the source is missing geo_values, how do we treat that missing
        value? We have two main options: (a) fill it in with zero, (b) fill it
        in with an average value. If `True`, we will fill missing values with an
        average of the non-missing values. This introduces statistical
        estimation into the dataset, so be sure that this is clear in the
        documentation of the signal and is intended. If `False`, we will fill
        missing values with zero. This can produce down-biased values, so this
        should also be clearly documented for our users.
    from_table_name: str
        The name of the table (we will suffix `ds_nodash` to it) to be used as
        the source of data, e.g. "delphi_nssp.pull_data".
    to_table_name: str
        The name of the table (we will suffix `ds_nodash` to it) to be used as
        the target of data, e.g. "delphi_nssp.pull_data_state".
    from_code: str
        The geo code type we are converting from. Must be one of the geo_types
        supported; see `LIT_GEO_TYPES` for a list.
    to_code: str
        The geo code type we are converting to. Must be one of the geo_types
        supported; see `LIT_GEO_TYPES` for a list.
    data_col: str | list[str]
        Numerical column in from_table_name that will be aggregated. If both
        `missing_fill_average` and `rate_like` are false, this can be multiple
        columns. Otherwise you will have to transform each column separately.
    group_by_cols: list[str]
        Columns of from_table_name to group by, e.g. `time_value`.
    crosswalk_version_id: int
        This should be hand specified, as it depends on the dataset. To see
        viable options, run the geomap DAG, then call `SELECT * FROM
        geomap.crosswalk_versions;` to get a list of the options. A reasonable
        default is 20250709, though you should talk to someone who has been
        managing the crosswalks.
    filter_conditions: str
        An SQL condition narrowing down results. See `map_count_like.sql` for
        where this filter gets injected. Note that the tables this filter can
        reference are: (a) the pair-wise crosswalk population data `crosswalk`,
        (b) the source data `data_table` (same as `from_table_name`), and (c)
        the source geo population data `source_geo_pop`. This useful for
        filtering datasets that may include multiple geo resolutions in the
        source data. For example, NSSP reports both county, state level, and
        national, so we have to filter to just state level before doing any
        aggregation (see the NSSP DAG for the filter condition example).
    from_geo_col: str
        Name of the column in `from_table_name` containing the `from_code`.
    to_geo_col: str
        Name of the column in `to_table_name` containing the `to_code`.
    crosswalk_table_name: str
        The name of the schema and table containing the geo_mapping. This is
        mostly used for internal testing.
    sql: str
        overwritten by GeomapOperator options, don't set it yourself.
    params:
        overwritten by other GeomapOperator options
    """
    assert from_code in geo_types, f"'{from_code}' is not in {geo_types}"
    assert to_code in geo_types, f"'{to_code}' is not in {geo_types}"

    if missing_fill_ave:
        # either of these imply that each column must be handled separately
        assert isinstance(data_col, str), "data_col must be a string"
        data_cols_list = [data_col]
    elif isinstance(data_col, str):
        data_cols_list = [data_col]
    else:
        data_cols_list = data_col
    assert isinstance(group_by_cols, list), "group_by_cols must be a list"

    # Select SQL file based on rate_like and missing_fill_ave
    if rate_like and missing_fill_ave:
        sql_file = "map_rate_like_fill_ave.sql"
    elif rate_like:
        sql_file = "map_rate_like.sql"
    elif missing_fill_ave:
        sql_file = "map_count_like_fill_ave.sql"
    else:
        sql_file = "map_count_like.sql"

    params = {
        "from_table_name": from_table_name,
        "to_table_name": to_table_name,
        "crosswalk_table_name": crosswalk_table_name,
        "from_code": from_code,
        "to_code": to_code,
        "data_cols": [(data_col, "val")],
        "group_by_cols": group_by_cols,
        "from_geo_col": from_geo_col,
        "to_geo_col": "geo_value",
        "filter_conditions": filter_conditions,
        "crosswalk_version": crosswalk_version_id,
        "source": source,
    }

    pg_hook.run_template(
        sql=Path(f"include/sql/common/geomap/{sql_file}"),
        params=params,
        context=context,
    )
