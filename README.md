`docker compose down && docker compose up airflow-init && docker compose pull && docker compose build --no-cache && docker compose up --remove-orphans -d`

It should be available at:
http://localhost:8080
u: airflow
p: airflow 

We will also need to create a connection to the postgres db. To create one via the web UI, from the “Admin” menu, select “Connections”, then click the Plus sign to “Add a new record” to the list of connections.

Fill in the fields as shown below. Note the Connection Id value, which we’ll pass as a parameter for the postgres_conn_id kwarg.
+Connection Id: tutorial_pg_conn
+Connection Type: postgres
+Host: postgres
+Schema: airflow
+Login: airflow
+Password: airflow
+Port: 5432