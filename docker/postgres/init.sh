#!/bin/bash
# Runs once, when the Postgres volume is empty: one database for Airflow, one for the data,
# and a read-only user for Grafana.
set -euo pipefail

psql -v ON_ERROR_STOP=1 -v airflow_pw="$AIRFLOW_DB_PASSWORD" -v mtg_pw="$WAREHOUSE_PASSWORD" \
     -v grafana_pw="$GRAFANA_DB_PASSWORD" --username "$POSTGRES_USER" --dbname postgres <<'SQL'
create role airflow login password :'airflow_pw';
create role mtg     login password :'mtg_pw';
create role grafana login password :'grafana_pw';
create database airflow owner airflow;
create database mtg     owner mtg;
\connect mtg
grant all on schema public to mtg;
-- everything that mtg creates later is readable by grafana
alter default privileges for role mtg grant usage  on schemas to grafana;
alter default privileges for role mtg grant select on tables  to grafana;
SQL
