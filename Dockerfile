FROM quay.io/astronomer/astro-runtime:12.7.1

ADD test_variables.json /test_variables.json

RUN airflow db migrate && \
    airflow variables import test_variables.json