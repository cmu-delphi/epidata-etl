FROM apache/airflow:2.10.3
COPY requirements.txt /
# airflow memray doesn't work with astronomner and causing isssues with pytest
# installing just for local runs
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" "airflow-memray==0.1.1" -r /requirements.txt