"""Map data between different geographic levels.

See https://github.com/cmu-delphi/epidata-etl/wiki/Geomapping-Documentation
for architecture details and instructions on adding new geographic types.
"""

from pathlib import Path
from typing import Literal, get_args, overload

from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi

LIT_GEO_KEY_TYPES = Literal[
    "county",
    "zip",
    "state",
    "msa",
    "hrr",
    "hsa_dha",
    "hsa_nci",
    "hhs",
    "census_region",
    "census_division",
    "nation",
    "vha_catchment",
    "sewershed",
    # The intersection of one msa and one state. Only pipeline-built crosswalks have it.
    "msa_state",
]
LIT_GEO_VALUE_TYPES = Literal[
    "state_num",
    "state_name",
    "county_name",
    "zip_name",
    "msa_name",
    "hsa_dha_name",
    "hsa_nci_name",
    "hrr_name",
    "vha_catchment_name",
]
LIT_GEO_TYPES = LIT_GEO_KEY_TYPES | LIT_GEO_VALUE_TYPES
geo_key_types = get_args(LIT_GEO_KEY_TYPES)
geo_value_types = get_args(LIT_GEO_VALUE_TYPES)
geo_types = geo_key_types + geo_value_types


# Overloads tie the return type to `return_sql`: True renders and returns the
# SQL string, False (default) executes it and returns None.
@overload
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
    data_col: str | list[str],
    group_by_cols: list[str],
    crosswalk_table_name: str,
    filter_conditions: str = "TRUE",
    crosswalk_keys: list[str] | None = None,
    from_geo_col: str = "geo_value",
    to_geo_col: str = "geo_value",
    data_col_to: str | list[str] = "value",
    explicit_null: str | dict[str, str] = "ave",
    *,
    return_sql: Literal[True],
) -> str: ...
@overload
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
    data_col: str | list[str],
    group_by_cols: list[str],
    crosswalk_table_name: str,
    filter_conditions: str = "TRUE",
    crosswalk_keys: list[str] | None = None,
    from_geo_col: str = "geo_value",
    to_geo_col: str = "geo_value",
    data_col_to: str | list[str] = "value",
    explicit_null: str | dict[str, str] = "ave",
    return_sql: Literal[False] = False,
) -> None: ...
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
    data_col: str | list[str],
    group_by_cols: list[str],
    crosswalk_table_name: str,
    filter_conditions: str = "TRUE",
    crosswalk_keys: list[str] | None = None,
    from_geo_col: str = "geo_value",
    to_geo_col: str = "geo_value",
    data_col_to: str | list[str] = "value",
    explicit_null: str | dict[str, str] = "ave",
    return_sql: bool = False,
) -> str | None:
    """Execute geomapping SQL to aggregate data from one geo level to another.

    Parameters
    ----------
    pg_hook
        Postgres hook to execute SQL with.
    context
        Airflow context dict (needs ``ti`` for template rendering).
    source
        Data source name / schema prefix.
    rate_like
        True for rate-like data (population-weighted average), False for
        count-like data (simple sum).
    missing_fill_ave
        When True, fill missing geo values with the population-weighted average
        of non-missing values. When False, treat missing as zero.
    from_table_name
        Source table name (may contain Airflow template variables).
    to_table_name
        Destination table name (may contain Airflow template variables).
    from_code
        Source geo code type (e.g. ``"county"``). Must be in ``LIT_GEO_TYPES``.
    to_code
        Target geo code type (e.g. ``"state"``). Must be in ``LIT_GEO_TYPES``.
    data_col
        Column(s) in ``from_table_name`` to aggregate. With ``missing_fill_ave``
        each column gets its own denominator, so a null in one column never
        changes another column's result.
    group_by_cols
        Columns to group by (e.g. ``["time_value"]``).
    crosswalk_table_name
        Schema-qualified per-version crosswalk table name. DAGs should resolve
        this from a pinned ``crosswalk_version_id`` via
        ``dags.common.pipeline.utils.crosswalk.resolve_crosswalk_table_task``.
    filter_conditions
        SQL WHERE clause fragment applied to the source data.
    crosswalk_keys
        More columns that the ``_pairs`` table and ``from_table_name`` must both
        match on, for crosswalks whose weights change with them (for example
        ``["time_value", "signal"]``). Only rate-like ave-fill supports them.
    from_geo_col
        Column in ``from_table_name`` containing the source geo code.
    to_geo_col
        Column name for the target geo code in the output table.
    data_col_to
        Output column name(s) corresponding to ``data_col``. When ``data_col``
        is a list, ``data_col_to`` must be a list of the same length.
    explicit_null
        Only for ``missing_fill_ave``. What a NULL or NaN value in a row that
        exists means, per data column (a dict keyed by ``data_col``, or one string
        for every column): ``"ave"`` (default) treats it as missing and fills it
        from the present geos, like a source geo with no row; ``"zero"`` treats it
        as a real zero, so the geo stays in the denominator. Choose per source: use
        ``"zero"`` only where the source's nulls are known to mean zero (for example
        censored low counts).
    return_sql
        When True, render and return the SQL string instead of executing it.
        Lets callers collect several geomap statements and run them together in
        a single transaction.
    """
    assert from_code in geo_types, f"'{from_code}' is not in {geo_types}"
    assert to_code in geo_key_types, f"'{to_code}' is not in {geo_key_types}"
    assert isinstance(group_by_cols, list), "group_by_cols must be a list"
    assert not crosswalk_keys or (rate_like and missing_fill_ave), "crosswalk_keys needs rate_like ave-fill"

    if isinstance(data_col, str):
        data_cols_list = [data_col]
    else:
        data_cols_list = data_col

    if isinstance(data_col_to, str):
        data_col_to_list = [data_col_to]
    else:
        data_col_to_list = data_col_to

    assert len(data_cols_list) == len(data_col_to_list), (
        f"data_col ({len(data_cols_list)}) and data_col_to ({len(data_col_to_list)}) must have the same length"
    )

    if rate_like and missing_fill_ave:
        sql_file = "map_rate_like_fill_ave.sql"
    elif rate_like:
        sql_file = "map_rate_like.sql"
    elif missing_fill_ave:
        sql_file = "map_count_like_fill_ave.sql"
    else:
        sql_file = "map_count_like.sql"

    explicit_null_by_col = (
        {col: explicit_null for col in data_cols_list} if isinstance(explicit_null, str) else dict(explicit_null)
    )
    assert set(explicit_null_by_col) <= set(data_cols_list), "explicit_null names a column that is not in data_col"
    explicit_null_by_col = {col: explicit_null_by_col.get(col, "ave") for col in data_cols_list}
    assert set(explicit_null_by_col.values()) <= {"ave", "zero"}, "explicit_null values must be 'ave' or 'zero'"
    assert missing_fill_ave or all(v == "ave" for v in explicit_null_by_col.values()), (
        "explicit_null='zero' needs missing_fill_ave (without it every null already counts as zero)"
    )

    params = {
        "from_table_name": from_table_name,
        "to_table_name": to_table_name,
        "crosswalk_table_name": crosswalk_table_name,
        "from_code": from_code,
        "to_code": to_code,
        "data_cols": list(zip(data_cols_list, data_col_to_list)),
        "group_by_cols": group_by_cols,
        "from_geo_col": from_geo_col,
        "to_geo_col": to_geo_col,
        "filter_conditions": filter_conditions,
        "crosswalk_keys": crosswalk_keys or [],
        "explicit_null": explicit_null_by_col,
        "source": source,
    }

    if return_sql:
        return pg_hook.render_sql(Path(f"include/sql/common/geomap/{sql_file}"), params, context)

    pg_hook.run_template(
        sql=Path(f"include/sql/common/geomap/{sql_file}"),
        params=params,
        context=context,
    )
    return None
