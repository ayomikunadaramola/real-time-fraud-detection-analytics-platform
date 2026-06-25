FROM apache/airflow:2.10.2

USER root

RUN apt-get update && apt-get install -y git && apt-get clean

USER airflow

RUN pip install --no-cache-dir dbt-postgres==1.9.0 psycopg2-binary