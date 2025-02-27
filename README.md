## Setup for testing
set up virtualenv with at least python 3.12

in test/.env add in absolute path for project dir
then run
```angular2html
source tests/.env
airflow db migrate
```
should see an airflow.cfg and airflow.db in the tests dir


## Setup for local run
`docker compose down && docker compose up airflow-init && docker compose pull && docker compose build --no-cache && docker compose up --remove-orphans -d`

It should be available at:
http://localhost:8080
u: airflow
p: airflow 

Add connection to db:
```
docker exec -it airflow-demo-airflow-webserver-1 airflow connections add postgres_default \
    --conn-type postgres \
    --conn-host postgres \
    --conn-schema airflow \
    --conn-login airflow \
    --conn-password airflow \
    --conn-port 5432

```
