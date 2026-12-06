#!/usr/bin/env bash
# Run the test suite inside the Airflow image (Java 17 + PySpark + Delta + Airflow), against the compose Postgres.
#
#   docker compose run --rm --no-deps -e API_DB_USER -e API_DB_PASSWORD \
#       -v ./tests:/opt/platform/tests -v ./pyproject.toml:/opt/platform/pyproject.toml \
#       -v ./airflow/dags:/opt/platform/airflow/dags \
#       -v ./infrastructure/docker/airflow/run_tests.sh:/opt/platform/run_tests.sh \
#       --entrypoint bash airflow-scheduler /opt/platform/run_tests.sh [pytest args]
#
# (API_DB_* exported in the calling shell, for the read-only-role tests; Git Bash: MSYS_NO_PATHCONV=1)
#
# Test-only packages are installed into the throw-away container with the Airflow constraints,
# so nothing Airflow pins (pydantic, starlette deps, pandas...) changes.
set -euo pipefail
cd /opt/platform
pip install --quiet --no-cache-dir \
  "pytest==8.3.4" "fastapi==0.115.6" \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.11.txt"
export PYTHONPATH=/opt/platform/src
exec python -m pytest -p no:cacheprovider --basetemp=/opt/platform/data/_tmp/pytest "$@"
