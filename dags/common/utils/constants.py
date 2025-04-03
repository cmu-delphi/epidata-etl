"""module for commonly used constants"""

sql_to_pd_type_dict = {
    "int4": "Int64",
    "float8": "float64",
    "float": "float64",
    "text": "str",
    "varchar": "str",
    "varchar(54)": "str",
    "varchar(200)": "str",
    "boolean": "bool",
    "timestamp": "datetime64[ns]",
    "date": "datetime64[ns]",
    "uuid": "object",
    "numeric": "float64",
    "json": "object",
}
