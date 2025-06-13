import io
from airflow.providers.postgres.hooks.postgres import PostgresHook
import uuid


def get_aws_creds_for_polars(aws_conn_id: str) -> dict[str, str]:
    """
    Get AWS credentials from the Airflow connection and return them as a dict
    for Polars.
    """
    from airflow.models.connection import Connection

    conn = Connection.get_connection_from_secrets(aws_conn_id)
    extras = json.loads(conn.extra)
    return {
        "aws_endpoint_url": extras["endpoint_url"],
        "aws_access_key_id": conn.login,
        "aws_secret_access_key": conn.password,
    }


def upload_streaming_csv_to_postgres(
    bytestream: io.BytesIO,
    postgres_conn_id: str,
    postgres_schema: str,
    postgres_table: str,
    mode: str = "trucate",
) -> None:
    """efficiently upload a csv into a postgres database

    :param bytestream: a stream of bytes from either a csv file, or some source designed to write to one (such as polars `sink_csv`). It should be at the start of the file.
    :param postgres_conn_id: the id of the postgres connection.
    :param postgres_schema: the schema of the target table. May be able to infer from context, needs work.
    :param postgres_table: the specific table to upload to; it must match the columns and types of the streamed csv. Currently unchecked.
    :param mode: one of "raw", "truncate", "unique". If "raw", we just insert the values as we get them. if "unique"
    """
    if mode == "truncate":
        sql_to_execute = f"""
                        TRUNCATE TABLE {postgres_schema}.{postgres_table};
                        COPY {postgres_schema}.{postgres_table} FROM STDIN (FORMAT CSV, HEADER);
                        """
    elif mode == "unique":
        raise NotImplementedError("needs a better method of handling duplicate keys")
        # build a temporary table, delete the entries to overwrite, add the new table, then delete the temporary table
        unique_id = uuid.uuid1().hex[:5]
        table_name = f"{postgres_schema}.{postgres_table}"
        create_table = f"""
        create table {table_name}__{unique_id}
        (like {table_name} INCLUDING DEFAULTS INCLUDING CONSTRAINTS INCLUDING INDEXES);
        """
        sql_to_execute = f"""
        {create_table}
        COPY {table_name}__{unique_id} FROM STDIN (FORMAT CSV, HEADER);
        INSERT INTO {table_name}
        SELECT * FROM {table_name}__{unique_id}
        ON CONFLICT {",".join(primary_key)} DO UPDATE;
                        """
    elif mode == "raw":
        # just append it to the table and move on
        sql_to_execute = f"""
                        COPY {postgres_schema}.{postgres_table} FROM STDIN (FORMAT CSV, HEADER);
                        """
    else:
        raise NotImplementedError(f"you gave the mode {mode}, which is not implemented")

    pg_hook = PostgresHook(postgres_conn_id=postgres_conn_id)
    with pg_hook.get_conn() as conn:
        with conn.cursor() as cursor:
            # Stream CSV bytes from disk buffer.
            cursor.copy_expert(
                sql_to_execute,
                bytestream,
            )
