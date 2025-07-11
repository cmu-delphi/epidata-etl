"""Operator for mapping between different geographic levels."""

from typing import Literal, get_args

from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

from dags.common.utils.geomap2 import CrosswalkManager

LIT_GEO_TYPES = Literal[
    "county",
    "zip",
    "state_abbr",
    "state_num",
    "state_name",
    "cbsa",
    "hrr",
    "hsa",
    "hhs",
    "county_name",
    "zip_name",
    "cbsa_name",
    "hsa_name",
    "hrr_name",
    "nation",
]
geo_types = get_args(LIT_GEO_TYPES)

# TODO we need a method of adjusting
# TODO we need to adjust the `county_names` so they don't contain state_abbr


# TODO the geo_crosswalk_manager needs to be manually run before this operator works correctly. If you get a "cross-database references are not implemented" error, that's actually what it's about (it thinks that geomap is in another ~castle~ database)
class GeomapOperator(SQLExecuteQueryOperator):
    """Extend the SQL operator to replace a geocode.

    Note that there are more parameters not listed which operate the same as
    they would in the base `SQLExecuteQueryOperator`.
    Parameters
    ----------
    normalized: bool
        Is the data normalized/unitless/rates? In that case, the populations are treated as a weight that sums to one. For counts however, population is used to allocate a fixed quantity of rates between geographies, e.g. subdividing county data and reaggregating it to zip data.
    data_table_name: str
        name of the table
    filter_conditions: str
       A sql condition narrowing down results; `cwt` refers to the crosswalk, dt
       refers to `data_table_name`. As an example to filter NSSP to just state
       level data, "dt.county == 'ALL' AND dt.geography != 'United States"'.
    sql: str
       overwritten by GeomapOperator options
    parameters:
       overwritten by other GeomapOperator options
    """

    # define the .__init__() method that runs when the DAG is parsed
    def __init__(
        self,
        normalized: bool,
        data_table_name: str,
        to_table_name: str,
        from_code: LIT_GEO_TYPES,
        to_code: LIT_GEO_TYPES,
        data_cols: list[str],
        group_by_cols: list[str],
        to_cols: list[str] | None = None,
        filter_conditions: str = "TRUE",
        from_geo_col: str = "geo_value",
        to_geo_col: str = "geo_value",
        crosswalk_schema: str = "geomap",
        crosswalk_table_name: str = "crosswalk_data",
        *args,
        **kwargs,
    ):
        """Initialize."""
        self.sql = self.custom_geomap_render
        kwargs["sql"] = self.custom_geomap_render
        # initialize the parent operator
        super().__init__(*args, **kwargs)
        # assign class variables
        assert from_code in geo_types, f"'{from_code}' is not in {geo_types}"
        assert to_code in geo_types, f"'{to_code}' is not in {geo_types}"
        if to_cols is None:
            to_cols = data_cols
        assert len(data_cols) == len(to_cols)
        to_cols_str = ", ".join(to_cols)
        data_cols_str = ", ".join(data_cols)
        group_by_cols_str = ", ".join(group_by_cols)
        self.normalized = normalized
        self.params = {
            "data_table_name": data_table_name,
            "to_table_name": to_table_name,
            "crosswalk_schema": crosswalk_schema,
            "crosswalk_table_name": crosswalk_table_name,
            "from_code": from_code,
            "to_code": to_code,
            "data_to_zip": zip(data_cols, to_cols),
            "data_cols_str": data_cols_str,
            "group_by_cols": group_by_cols,
            "group_by_cols_str": group_by_cols_str,
            "to_cols_str": to_cols_str,
            "from_geo_col": from_geo_col,
            "to_geo_col": to_geo_col,
            "filter_conditions": filter_conditions,
        }

    def pre_execute(self, context):  # Airflow requires `context` # noqa: ARG002
        """Sets up variables for `execute` that need run context."""
        # write to Airflow task logs
        self.log.info("Starting Geo-mapping")
        # # ^ this should possibly be
        # crosswalk_name = crosswalk_manager.get_crosswalk_data(
        #     datetime.datetime(*context["ds"].split("-")),
        # )
        # # unclear if we should be using the latest version of the crosswalk,
        # # or the version of the crosswalk that was in use at the time
        # self.sql.replace(  # sql is known to be a string b/c we made it # type: ignore
        #     "FILLER_CROSSWALK_VERSION",
        #     str(crosswalk_version),
        # )

    # note that we're relying on SQLExecuteQueryOperator's execute method

    def custom_geomap_render(self, context, jinja_env):
        """Intervene in the jinja template evaluation.

        We're interrupting the default renderer to:
        1. get the relevant version of the crosswalk
        2. render twice, since some of the parameters may themselves contain
        template variables (e.g. `to_table_name`).

        That this is possible is briefly discussed here: https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/operators.html#jinja-templating
        See also the base operator for the creation.
                Parameters
                ----------
                context: Dict
                    Values to apply on templated content
                jinja_env: jinja2.Environment
                    Jinja environment. Can be provided to avoid re-creating
                    Jinja environments during recursion.
        """
        self.log.info("Starting pre_render processing")
        if self.normalized:
            data = "map_normalized.sql"
        else:
            data = "map_unnormalized.sql"
        self.sql = data
        CrosswalkManager(self.get_db_hook(), self.params["crosswalk_schema"]).get_version_id_for_date(context["ds"])
        crosswalk_manager = CrosswalkManager(
            self.get_db_hook(),
            self.params["crosswalk_schema"],
        )
        crosswalk_version = crosswalk_manager.get_latest_version()
        context["params"]["crosswalk_version"] = crosswalk_version
        self.log.info("rendering")
        first_pass = context["task"].render_template(data, context, jinja_env)
        return context["task"].render_template(first_pass, context, jinja_env)
