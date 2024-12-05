import json
import requests
from airflow.models import Connection
from airflow.settings import Session
from airflow.utils.db import provide_session


connection_id = "tutorial_pg_conn"
connection_type = "postgres"
host = "postgres"
schema = "airflow"
login = "airflow"
password = "airflow"
port = 5432


conn = Connection(
    conn_id=connection_id,
    conn_type=connection_type,
    host=host,
    schema=schema,
    login=login,
    password=password,
    port=port
)

# Function to add the connection to the Airflow database
@provide_session
def add_connection(session=None):
    if not session.query(Connection).filter(Connection.conn_id == connection_id).first():
        session.add(conn)
        session.commit()
        print(f"Connection {connection_id} created successfully.")
    else:
        print(f"Connection {connection_id} already exists.")

# Add the connection
add_connection()