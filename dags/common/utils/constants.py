"""module for commonly used constants"""

import polars as pl

# TODO: Tried to be comprehensive. Might be missing more obscure types.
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
    "float4",  # real
    "float8",  # double precision
    "float",  # double precision
    "numeric",  # arbitrary precision decimal
    "real",  # real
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
# https://pandas.pydata.org/docs/reference/arrays.html
# https://pandas.pydata.org/docs/user_guide/basics.html#dtypes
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
# https://docs.pola.rs/api/python/stable/reference/datatypes.html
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
