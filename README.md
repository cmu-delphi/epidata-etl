`docker compose down && docker compose up airflow-init && docker compose pull && docker compose build --no-cache && docker compose up --remove-orphans -d`

It should be available at:
http://localhost:8080
u: airflow
p: airflow 

Go in the webserver container:
airflow connections add tutorial_pg_conn \
    --conn-type postgres \
    --conn-host postgres \
    --conn-schema airflow \
    --conn-login airflow \
    --conn-password airflow \
    --conn-port 5432