# Airflow, plus a separate Python environment for the pipeline (mtgflow, fcicube, dbt).
FROM apache/airflow:3.4.1-python3.12

USER root
RUN mkdir -p /opt/mtgflow && chown airflow /opt/mtgflow

USER airflow
WORKDIR /opt/mtgflow
RUN python -m venv venv
COPY pyproject.toml README.md LICENSE ./
COPY src src
RUN PIP_USER=false venv/bin/pip install --no-cache-dir ".[dbt]"
COPY config config
COPY dbt dbt
COPY dags /opt/airflow/dags

WORKDIR /opt/airflow
