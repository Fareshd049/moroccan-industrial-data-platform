#!/usr/bin/env bash
# -----------------------------------------------------------------------------
# PostgreSQL 16 bootstrap (runs once, when the data volume is empty).
#
# Creates, with least privilege:
#   * ${AIRFLOW_DB}    owned by ${AIRFLOW_DB_USER}   - Airflow metadata
#   * ${WAREHOUSE_DB}  owned by ${WAREHOUSE_USER}    - operational source schema,
#                                                      lake loads, warehouse, dbt marts
#   * ${API_DB_USER}   read-only on analytical schemas (API + Power BI)
#
# Passwords come exclusively from environment variables (.env, never committed).
# The script is idempotent: roles/databases are created only if missing.
# -----------------------------------------------------------------------------
set -euo pipefail

: "${AIRFLOW_DB:?}" "${AIRFLOW_DB_USER:?}" "${AIRFLOW_DB_PASSWORD:?}"
: "${WAREHOUSE_DB:?}" "${WAREHOUSE_USER:?}" "${WAREHOUSE_PASSWORD:?}"
: "${API_DB_USER:?}" "${API_DB_PASSWORD:?}"

run_psql() {
  psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --no-password "$@"
}

echo "[init] creating roles and databases"
run_psql --dbname postgres \
  -v airflow_db="$AIRFLOW_DB" -v airflow_user="$AIRFLOW_DB_USER" -v airflow_pw="$AIRFLOW_DB_PASSWORD" \
  -v wh_db="$WAREHOUSE_DB" -v wh_user="$WAREHOUSE_USER" -v wh_pw="$WAREHOUSE_PASSWORD" \
  -v api_user="$API_DB_USER" -v api_pw="$API_DB_PASSWORD" <<'EOSQL'
-- roles (\gexec executes the generated statement only when the role is missing)
SELECT format('CREATE ROLE %I LOGIN PASSWORD %L', :'airflow_user', :'airflow_pw')
 WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = :'airflow_user') \gexec
SELECT format('CREATE ROLE %I LOGIN PASSWORD %L', :'wh_user', :'wh_pw')
 WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = :'wh_user') \gexec
SELECT format('CREATE ROLE %I LOGIN PASSWORD %L', :'api_user', :'api_pw')
 WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = :'api_user') \gexec

-- databases
SELECT format('CREATE DATABASE %I OWNER %I', :'airflow_db', :'airflow_user')
 WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = :'airflow_db') \gexec
SELECT format('CREATE DATABASE %I OWNER %I', :'wh_db', :'wh_user')
 WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = :'wh_db') \gexec

-- only the owning roles (and roles granted CONNECT below) may connect
SELECT format('REVOKE ALL ON DATABASE %I FROM PUBLIC', :'airflow_db') \gexec
SELECT format('REVOKE ALL ON DATABASE %I FROM PUBLIC', :'wh_db') \gexec
SELECT format('GRANT CONNECT ON DATABASE %I TO %I', :'wh_db', :'api_user') \gexec
EOSQL

echo "[init] creating schemas and read-only grants in ${WAREHOUSE_DB}"
run_psql --dbname "$WAREHOUSE_DB" \
  -v wh_user="$WAREHOUSE_USER" -v api_user="$API_DB_USER" <<'EOSQL'
-- Schemas are owned by the ETL role.
--   source_ops    : simulated operational (OLTP) system - extraction source
--   audit         : ingestion watermarks, pipeline runs, quality results
--   staging_load  : transient landing tables for lake -> warehouse loads
--   warehouse     : star schema (dimensions + facts)
--   dbt_staging / dbt_intermediate / marts : dbt layers
--   bi            : Power BI-facing views
SELECT format('CREATE SCHEMA IF NOT EXISTS %I AUTHORIZATION %I', s, :'wh_user')
  FROM unnest(ARRAY['source_ops','audit','staging_load','warehouse',
                    'dbt_staging','dbt_intermediate','marts','bi']) AS s \gexec

REVOKE CREATE ON SCHEMA public FROM PUBLIC;

-- read-only role: only the analytical, consumer-facing schemas
SELECT format('GRANT USAGE ON SCHEMA %I TO %I', s, :'api_user')
  FROM unnest(ARRAY['warehouse','marts','bi','audit']) AS s \gexec
SELECT format('ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA %I GRANT SELECT ON TABLES TO %I',
              :'wh_user', s, :'api_user')
  FROM unnest(ARRAY['warehouse','marts','bi','audit']) AS s \gexec
EOSQL

echo "[init] done"
