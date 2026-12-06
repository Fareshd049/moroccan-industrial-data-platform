# -----------------------------------------------------------------------------
# Airflow 2.10.5 (Python 3.11) + OpenJDK 17 + PySpark 3.5.4 + Delta Lake 3.2.1
# + dbt-postgres 1.8 (isolated virtualenv).
#
# Spark runs in local mode inside the task process: no separate Spark cluster.
# Jars (Delta + PostgreSQL JDBC) are downloaded at build time so that the
# pipeline never needs internet access at runtime.
# -----------------------------------------------------------------------------
ARG AIRFLOW_VERSION=2.10.5
ARG PYTHON_VERSION=3.11
FROM apache/airflow:${AIRFLOW_VERSION}-python${PYTHON_VERSION}

ARG AIRFLOW_VERSION=2.10.5
ARG PYTHON_VERSION=3.11
ARG DELTA_VERSION=3.2.1
ARG PG_JDBC_VERSION=42.7.4

USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps curl \
 && apt-get clean && rm -rf /var/lib/apt/lists/* \
 && ln -sfn "$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")" /opt/java-home

ENV JAVA_HOME=/opt/java-home \
    SPARK_EXTRA_JARS_DIR=/opt/spark-jars

RUN mkdir -p ${SPARK_EXTRA_JARS_DIR} \
 && curl -fsSL -o ${SPARK_EXTRA_JARS_DIR}/delta-spark_2.12-${DELTA_VERSION}.jar \
      https://repo1.maven.org/maven2/io/delta/delta-spark_2.12/${DELTA_VERSION}/delta-spark_2.12-${DELTA_VERSION}.jar \
 && curl -fsSL -o ${SPARK_EXTRA_JARS_DIR}/delta-storage-${DELTA_VERSION}.jar \
      https://repo1.maven.org/maven2/io/delta/delta-storage/${DELTA_VERSION}/delta-storage-${DELTA_VERSION}.jar \
 && curl -fsSL -o ${SPARK_EXTRA_JARS_DIR}/postgresql-${PG_JDBC_VERSION}.jar \
      https://repo1.maven.org/maven2/org/postgresql/postgresql/${PG_JDBC_VERSION}/postgresql-${PG_JDBC_VERSION}.jar \
 && chmod -R a+r ${SPARK_EXTRA_JARS_DIR}

USER airflow

# Pipeline dependencies, resolved against the official Airflow constraints so
# that nothing Airflow depends on is upgraded/downgraded.
COPY infrastructure/docker/airflow/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /tmp/requirements.txt \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

# dbt lives in its own virtualenv: its dependency tree conflicts with Airflow's.
RUN python -m venv /opt/airflow/dbt-venv \
 && /opt/airflow/dbt-venv/bin/pip install --no-cache-dir dbt-core==1.8.9 dbt-postgres==1.8.2

# One time-zone database everywhere (IANA 2026f): Java 17.0.21 already ships 2026f, but Airflow's constraints pin
# pytz/tzdata to 2025a and Debian's /usr/share/zoneinfo is 2024b. Morocco's rules changed on 2026-09-20, so mixed
# versions convert the same Africa/Casablanca time to UTC an hour apart (Spark vs pandas/pendulum).
# pytz/tzdata are dependency-free data packages: overriding the pin is safe. PYTHONTZPATH="" makes zoneinfo
# (pendulum, Airflow schedules) use the tzdata package instead of the stale system files.
RUN pip install --no-cache-dir --no-deps "pytz==2026.6" "tzdata==2026.6"

ENV PYTHONTZPATH="" \
    PYTHONPATH=/opt/platform/src \
    MIOP_PROJECT_ROOT=/opt/platform \
    DBT_BIN=/opt/airflow/dbt-venv/bin/dbt \
    DBT_PROFILES_DIR=/opt/platform/dbt
