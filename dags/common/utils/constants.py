"""module for commonly used constants"""

import polars as pl

# Tried to be comprehensive. Add here as needed.
# https://www.postgresql.org/docs/current/datatype.html
postgres_types = {
    # Numeric types
    "int",  # int
    "integer",  # int
    "int4",  # int
    "smallint",  # smallint
    "int2",  # smallint
    "bigint",  # bigint
    "int8",  # bigint
    "float4",  # single precision
    "real",  # single precision
    "float8",  # double precision
    "float",  # double precision
    "numeric",  # arbitrary precision decimal
    "decimal",  # arbitrary precision decimal
    "double precision",  # double precision
    "smallserial",  # auto-incrementing smallint
    "serial",  # auto-incrementing integer
    "bigserial",  # auto-incrementing bigint
    # Text types
    "text",  # variable length string (no limit)
    "varchar",  # variable length string (with limit)
    "char",  # fixed length string (with limit)
    "citext",  # case-insensitive text
    # Date and time types
    "date",  # date (no time)
    "time",  # time (no date)
    "timestamp",  # timestamp (no time zone)
    "timestamptz",  # timestamp with time zone
    "interval",  # interval
    # Boolean types
    "boolean",
    # Binary
    "bytea",  # binary data
    # UUID types
    "uuid",  # universally unique identifier
    # JSON types
    "json",  # JSON data
    "jsonb",  # JSON data with additional features
}

# Pandas types:
# - https://pandas.pydata.org/docs/reference/arrays.html
# - https://pandas.pydata.org/docs/user_guide/basics.html#dtypes
sql_to_pandas_type_dict = {
    # Integers
    "smallint": "Int16",
    "int2": "Int16",
    "integer": "Int32",
    "int": "Int32",
    "int4": "Int32",
    "bigint": "Int64",
    "int8": "Int64",
    "smallserial": "Int16",
    "serial": "Int32",
    "bigserial": "Int64",
    # Floats
    "real": "float32",
    "float4": "float32",
    "float8": "float64",
    "float": "float64",
    "double precision": "float64",
    "numeric": "float64",  # Arbitrary precision decimal. Will lose precision.
    "decimal": "float32",  # Arbitrary precision decimal. Will lose precision.
    # Text
    "text": "string",
    "varchar": "string",
    "char": "string",
    "citext": "string",
    # Boolean
    "boolean": "bool",
    # Date and time
    "date": "datetime64[ns]",
    "timestamp": "datetime64[ns]",
    "timestamptz": "datetime64[ns]",  # Should be `datetime64[ns, UTC]` or whatever tz the column has.
    "time": "object",  # No clean pandas equivalent.
    "interval": "timedelta64[ns]",
    # UUID
    "uuid": "string",
    # JSON
    "json": "object",
    "jsonb": "object",
}

# Polars types:
# - https://docs.pola.rs/api/python/stable/reference/datatypes.html
# - constants.py in the same directory.
sql_to_polars_type_dict = {
    # Integers
    "smallint": pl.Int16(),
    "int2": pl.Int16(),
    "integer": pl.Int32(),
    "int": pl.Int32(),
    "int4": pl.Int32(),
    "bigint": pl.Int64(),
    "int8": pl.Int64(),
    "smallserial": pl.Int16(),
    "serial": pl.Int32(),
    "bigserial": pl.Int64(),
    # Floats
    "real": pl.Float32(),
    "float4": pl.Float32(),
    "double precision": pl.Float64(),
    "float8": pl.Float64(),
    "numeric": pl.Float64(),  # Arbitrary precision decimal. Will lose precision.
    "decimal": pl.Float64(),  # Arbitrary precision decimal. Will lose precision.
    # Text
    "text": pl.String(),
    "varchar": pl.String(),
    "char": pl.String(),
    "citext": pl.String(),
    # Boolean
    "boolean": pl.Boolean(),
    # Date and time
    "date": pl.Date(),
    "timestamp": pl.Datetime(),
    "timestamptz": pl.Datetime(time_zone="*"),  # TODO: should test the timezone bits of this
    "time": pl.Time(),
    "interval": pl.Duration(),
    # UUID
    "uuid": pl.String(),
    # JSON
    "json": pl.String(),
    "jsonb": pl.Binary(),
}
# Opinionated transformations in the other direction. Should mostly be used for
# testing convenience.
pandas_to_sql_type_dict = {
    # Integers
    "Int16": "smallint",
    "Int32": "integer",
    "Int64": "bigint",
    # Floats
    "Float32": "real",
    "Float64": "double precision",
    # Text
    "String": "text",
    # Boolean
    "Boolean": "boolean",
    # Date and time
    "Datetime": "timestamp",
    "Time": "time",
    "Duration": "interval",
}
polars_to_sql_type_dict = {
    # Integers
    pl.Int16(): "smallint",
    pl.Int32(): "integer",
    pl.Int64(): "bigint",
    # Floats
    pl.Float32(): "real",
    pl.Float64(): "double precision",
    # Text
    pl.String(): "text",
    # Boolean
    pl.Boolean(): "boolean",
    # Date and time
    pl.Date(): "date",
    pl.Datetime(): "timestamp",
    pl.Time(): "time",
    pl.Duration(): "interval",
}

# Default parameters for when Variable doesn't exist.
# Chosen arbitrarily, feel free to modify.
DEFAULT_PARAMS = {
    "schedule": "0 19 * * 5",
    "start_date": "2020-02-01",
    "geos": ["state_abbr", "hhs", "hrr", "nation"],
    "s3_bucket": "localdev",
    "db_conn_id": "postgres_default",
    "aws_conn_id": "aws_default",
    "dataset_id": "placeholder_dataset_id",
    "export_path": "/opt/airflow/stash/receiving",
    "columns_to_keep": [],
    "signals": {},
    "catchup": False,
}
