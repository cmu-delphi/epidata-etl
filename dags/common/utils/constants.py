"""module for commonly used constants"""

from __future__ import annotations

from collections import defaultdict
from typing import TYPE_CHECKING

import pendulum
from airflow.sdk import Param
from airflow.timetables.events import EventsTimetable

# These only exist for type checkers, allowing us to save memory at runtime.
if TYPE_CHECKING:
    import polars as pl

# useful tags
TAG_ASSET_CONSUMER = "asset_consumer"
TAG_ASSET_GENERATOR = "asset_generator"
TAG_BACKFILL = "backfill"
TAG_REAL_INDICATOR = "indicator"
TAG_UNDER_CONSTRUCTION = "under_construction"
TAG_DEPRECATED = "deprecated"

# Metadata parameters for a given DAG run.
VERSIONING_DAG_RUN_PARAMS = {
    "userid": Param(
        default="root",
        type="string",
        description="A free-form field for identifying the user who ran the pipeline.",
    ),
    "version_history_comment": Param(
        default="",
        type=["null", "string"],
        description="A free-form metadata comment about the pipeline run.",
    ),
    "add_versioning_debug_comments": Param(
        default=False,
        type="boolean",
        description="Useful for debugging insertion operations. For each operation that happens on the table, this adds a brief comment on what operations have occured.",
    ),
}


def get_postgres_types() -> set[str]:
    """Get a set of all Postgres types we care about.

    Tried to be comprehensive. Add here as needed.
    https://www.postgresql.org/docs/current/datatype.html"""
    return {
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


def get_sql_to_pandas_type_dict() -> dict[str, str]:
    """Get a map from SQL types to Pandas types.

    Pandas types:
    - https://pandas.pydata.org/docs/reference/arrays.html
    - https://pandas.pydata.org/docs/user_guide/basics.html#dtypes"""
    return {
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
        "float": "float64",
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


def get_sql_to_polars_type_dict() -> dict[str, pl.DataType]:
    """Get a map from SQL types to Polars types.

    Polars types:
    - https://docs.pola.rs/api/python/stable/reference/datatypes.html
    - constants.py in the same directory."""
    import polars as pl

    return {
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


def get_pandas_to_sql_type_dict() -> dict[str, str]:
    """Get a map from Pandas types to SQL types.

    Opinionated transformations in the other direction. Should mostly be used for
    testing convenience."""
    return {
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


def get_polars_to_sql_type_dict() -> dict[pl.DataType, str]:
    """Get a map from Polars types to SQL types.

    Opinionated transformations in the other direction. Should mostly be used for
    testing convenience."""
    import polars as pl

    return {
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


# Timestamp used in file path generation. Note that these contain no tz information, but our
# convention is to always use UTC. Make sure to be explicit i.e. pendulum.now(tz='UTC')
# datetime format string (likely unused, here for reference)
# TIMESTAMP_FORMAT = "%Y%m%dT%H%M%s"
# pendulum format string
TIMESTAMP_FORMAT = "YYYYMMDDTHHmmss"
VERBOSE_TIMESTAMP_FORMAT = "YYYY-MM-DDTHH:mm:ss"
VERBOSE_TIMESTAMP_DATETIME_FORMAT = "%Y-%m-%dT%H:%M:%S"
TIMESTAMP_REGEX = r"\d{4}\d{2}\d{2}T\d{2}\d{2}\d{2}"

# General development test date; this is a single date to avoid a bunch of spurious runs
# if there is a pipeline that needs a different time, identify it using the pipeline_id
DEVELOPMENT_BACKFILL_DATE_DICT = defaultdict(lambda: "2024-09-13T12:00:00")

DEVELOPMENT_SCHEDULE_DICT = defaultdict(
    lambda: EventsTimetable(
        event_dates=[pendulum.from_format(DEVELOPMENT_BACKFILL_DATE_DICT["default"], VERBOSE_TIMESTAMP_FORMAT)]
    )
)
for key, item in DEVELOPMENT_BACKFILL_DATE_DICT.items():
    DEVELOPMENT_SCHEDULE_DICT[key] = EventsTimetable(
        event_dates=[pendulum.from_format(DEVELOPMENT_BACKFILL_DATE_DICT["default"], VERBOSE_TIMESTAMP_FORMAT)]
    )
# if you want to replicate the development CI/CD behavior, set this to DEFAULT_DEVELOPMENT_SCHEDULE
DEFAULT_LOCAL_SCHEDULE = DEVELOPMENT_SCHEDULE_DICT["default"]
