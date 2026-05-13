"""Operator for mapping between different geographic levels."""

from collections.abc import Sequence
from typing import Literal, get_args

import psycopg2

from dags.common.pipeline.operators.sql_double_template import SQLExecuteQueryDoubleOperator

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


class GeomapOperator(SQLExecuteQueryDoubleOperator):
    """Extend the SQL operator to replace a geocode.

    Note that there are more parameters not listed which operate the same as
    they would in the base `SQLExecuteQueryOperator`.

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

    templated_fields: Sequence[str] = (
        "from_table_name",
        "to_table_name",
        "data_col",
    )

    # define the .__init__() method that runs when the DAG is parsed
    def __init__(
        self,
        source: str,
        rate_like: bool,
        missing_fill_ave: bool,
        from_table_name: str,
        to_table_name: str,
        from_code: LIT_GEO_TYPES,
        to_code: LIT_GEO_TYPES,
        data_col: str | list[str],
        group_by_cols: list[str],
        crosswalk_version_id: int,
        filter_conditions: str = "TRUE",
        from_geo_col: str = "geo_value",
        to_geo_col: str = "geo_value",
        crosswalk_table_name: str = "geomap.crosswalk_data",
        data_col_to: list[str] = ["val"],
        *args,
        **kwargs,
    ):
        """Initialize."""
        # Make sure geocodes are valid
        assert from_code in geo_types, f"'{from_code}' is not in {geo_types}"
        assert to_code in geo_types, f"'{to_code}' is not in {geo_types}"

        if missing_fill_ave:
            # either of these imply that each column must be handled separately
            assert isinstance(data_col, str), "data_col must be a string"
            # Left over from when data_cols was a list[str]. Might use it again in the future.
            data_cols_list = [data_col]
        elif isinstance(data_col, str):
            data_cols_list = [data_col]
        else:
            data_cols_list = data_col
        assert isinstance(group_by_cols, list), "group_by_cols must be a list"
        # Assign class variables
        self.rate_like = rate_like
        self.missing_fil_ave = missing_fill_ave
        self.params = {
            "from_table_name": from_table_name,
            "to_table_name": to_table_name,
            "crosswalk_table_name": crosswalk_table_name,
            "from_code": from_code,
            "to_code": to_code,
            "data_cols": list(zip(data_cols_list, data_col_to)),
            "group_by_cols": group_by_cols,
            "from_geo_col": from_geo_col,
            "to_geo_col": to_geo_col,
            "filter_conditions": filter_conditions,
            "crosswalk_version": crosswalk_version_id,
            "source": source,
        }
        # Determine which SQL file to use based on the class variables
        if self.rate_like and self.missing_fil_ave:
            self.sql = "map_rate_like_fill_ave.sql"
        elif self.rate_like and not self.missing_fil_ave:
            self.sql = "map_rate_like.sql"
        elif not self.rate_like and self.missing_fil_ave:
            self.sql = "map_count_like_fill_ave.sql"
        elif not self.rate_like and not self.missing_fil_ave:
            self.sql = "map_count_like.sql"
        else:
            raise Exception("logically impossible to get here")

        # Assign the SQL file to the class variable
        kwargs["sql"] = self.sql
        kwargs["params"] = self.params
        # Initialize the parent SQLExecuteQueryOperator
        super().__init__(*args, **kwargs)

    def execute(self, context):
        # Tiny test query to make sure the crosswalk data is loaded.
        try:
            hook = self.get_db_hook()
            hook.get_conn().cursor().execute(f"SELECT * FROM {self.params['crosswalk_table_name']} LIMIT 1;")
        except psycopg2.errors.UndefinedTable:
            raise ValueError(
                "Error executing GeomapOperator: crosswalk data is not loaded. "
                "Please run the geo_crosswalk_manager DAG to load the crosswalk data."
            )
        # Actually execute the operator.
        return super().execute(context)
