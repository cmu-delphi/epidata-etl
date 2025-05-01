"""module for commonly used constants"""

sql_to_pd_type_dict = {
    "int4": "Int64",
    "bigint": "Int64",
    "float8": "float64",
    "float": "float64",
    "numeric": "float64",
    "text": "str",
    "varchar": "str",
    "boolean": "bool",
    "timestamp": "datetime64[ns]",
    "date": "datetime64[ns]",
    "uuid": "object",
    "numeric": "float64",
    "json": "object",
}
