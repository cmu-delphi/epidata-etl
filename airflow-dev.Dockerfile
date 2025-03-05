FROM apache/airflow:2.10.3
COPY airflow-dev.requirements.txt /
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /airflow-dev.requirements.txt