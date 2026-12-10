# Moroccan Industrial Operations Data Platform

[![CI](https://github.com/Fareshd049/moroccan-industrial-data-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/Fareshd049/moroccan-industrial-data-platform/actions/workflows/ci.yml)

An end-to-end, locally runnable data platform for **Noria Industrial Group**, a fictional Moroccan company that
operates a fleet of 560 trucks and heavy machines in mining, port logistics, distribution, construction,
agriculture and utilities. All sites, cities and coordinates are real Moroccan places; all data is synthetic.

It covers the full lifecycle: synthetic source systems, ingestion, a Bronze/Silver/Gold lakehouse in
PySpark + Delta Lake, a PostgreSQL star schema, dbt marts, Airflow orchestration, a data-quality gate,
a FastAPI analytics API and Power BI–ready views.

> Capabilities, known limitations and next steps: [docs/roadmap.md](docs/roadmap.md)

## Business questions it answers

* How much fuel do we buy, where, at what price, and how efficiently is it used (L/100 km, L/h)?
* Which vehicles show **sustained over-consumption** (fuel fraud / leaks) or **impossible refuels**?
* What do maintenance and downtime cost per department, and what is the MTTR?
* How available and utilised is the fleet?
* Can the numbers be trusted? (quarantine rates, schema contracts, reconciliation tests)

## Architecture

```mermaid
flowchart LR
  subgraph Sources["Simulated source systems"]
    ERP["ERP / HR exports<br/>CSV master data"]
    FC["Fuel-card provider<br/>monthly CSV"]
    CMMS["CMMS<br/>JSON work orders"]
    TEL["Telematics<br/>JSONL.gz per day"]
    TMS[("TMS PostgreSQL<br/>source_ops")]
    EXT["External REST API<br/>fuel prices, weather"]
  end

  subgraph Lake["Lakehouse (PySpark + Delta Lake, data/)"]
    B["Bronze<br/>raw + lineage metadata<br/>Parquet, idempotent"]
    S["Silver<br/>typed, validated, UTC,<br/>PII-hashed + quarantine"]
    G["Gold<br/>star schema, KPIs,<br/>fuel anomalies"]
  end

  subgraph WH["PostgreSQL 16 (industrial_ops)"]
    W["warehouse<br/>dims + facts"]
    D["dbt: staging → intermediate<br/>→ marts → bi views"]
    A["audit<br/>runs + DQ results"]
  end

  ERP & FC & CMMS & TEL -->|checksum manifest| B
  TMS -->|updated_at watermark| B
  EXT -->|paginated, retries| B
  B --> S --> G
  G -->|quality gate| W --> D
  D --> API["FastAPI<br/>analytics API"]
  D --> PBI["Power BI<br/>(bi schema)"]
  AF{{"Airflow 2.10<br/>LocalExecutor"}} -.orchestrates.-> B & S & G & W & D
```

Daily DAG (`miop_daily_pipeline`, 02:00 Africa/Casablanca):

```
check_source_availability → [extract_files ‖ extract_api ‖ extract_db] → validate_bronze
  → silver_transform → gold_transform → quality_gate → load_warehouse → dbt_build
  → publish_quality_report → notify_completion
```

Weekly DAG (`miop_lake_maintenance`, Sunday 05:00): `bronze_retention → delta_vacuum`.

## Stack

| Concern | Choice |
|---|---|
| Processing | PySpark 3.5.4 (local mode) + Delta Lake 3.2.1, Java 17 |
| Orchestration | Airflow 2.10.5, LocalExecutor (webserver + scheduler), custom image |
| Warehouse | PostgreSQL 16 (container, host port **5433**) |
| Transformation / tests | dbt-core 1.8 + dbt-postgres (32 models, 102 tests) |
| API | FastAPI + psycopg2 pool, read-only role |
| Tooling | uv, Ruff, pytest, GitHub Actions (workflow file) |

## Run it locally

Prerequisites: Docker Desktop (WSL 2 backend on Windows), ~12 GB RAM for Docker, ~6 GB disk.

```bash
cp .env.example .env              # then replace every change_me (any characters are allowed)
docker compose up -d --build      # postgres, airflow-init/webserver/scheduler, source-api, api
docker compose ps                 # every service should be "healthy"
```

| Service | URL |
|---|---|
| Airflow UI | http://localhost:8080 (admin user from `.env`) |
| Analytics API (OpenAPI docs) | http://localhost:8000/docs |
| Mock external API | http://localhost:8001/docs |
| PostgreSQL | `localhost:5433`, database `industrial_ops` |

Run the pipeline:

```bash
# 1. generate the synthetic sources + seed the operational DB (one-off)
docker compose exec airflow-scheduler airflow dags unpause miop_bootstrap_sources
docker compose exec airflow-scheduler airflow dags trigger miop_bootstrap_sources
# 2. the daily pipeline (or wait for 02:00)
docker compose exec airflow-scheduler airflow dags unpause miop_daily_pipeline
docker compose exec airflow-scheduler airflow dags trigger miop_daily_pipeline
```

Query the results:

```bash
curl localhost:8000/fleet/summary
curl "localhost:8000/fuel/consumption?year_month_from=2026-01&department_id=DEP02"
curl localhost:8000/vehicles/V00176/performance
curl "localhost:8000/fuel/anomalies?severity=high&limit=20"
curl localhost:8000/maintenance/summary
curl localhost:8000/quality/report
```

Every step is also a CLI command (`python -m miop --help`): `generate`, `validate-sources`, `ingest`,
`seed-source-db`, `silver`, `gold`, `quality`, `load-warehouse`, `dbt build`, `retention`, `vacuum`.

## Tests

```bash
uv sync --all-extras --group dev --group dbt
uv run ruff check src tests airflow && uv run ruff format --check src tests airflow
uv run pytest -m "not spark and not integration"           # unit tests, no Docker needed

# Full suite (unit + Spark + Airflow DAGs + integration) inside the Airflow image against the compose Postgres.
# The reader-role tests need API_DB_USER / API_DB_PASSWORD exported in your shell (the scheduler doesn't hold them).
# Git Bash on Windows: prefix with MSYS_NO_PATHCONV=1 so /opt/... paths are not rewritten.
docker compose run --rm --no-deps -e API_DB_USER -e API_DB_PASSWORD \
  -v ./tests:/opt/platform/tests -v ./pyproject.toml:/opt/platform/pyproject.toml \
  -v ./airflow/dags:/opt/platform/airflow/dags \
  -v ./infrastructure/docker/airflow/run_tests.sh:/opt/platform/run_tests.sh \
  --entrypoint bash airflow-scheduler /opt/platform/run_tests.sh
```

## Repository layout

```
src/miop/            Python package
  generators/        synthetic source systems (fixed seed, injected defects, fraud ground truth)
  ingestion/         files / REST / PostgreSQL → Bronze (incremental, idempotent)
  processing/        Spark session, lake helpers, silver/ and gold/ jobs
  warehouse/         Gold → PostgreSQL loader (staging + transactional upsert)
  quality/           data-quality suite, report, gate
  api/               analytics FastAPI;  source_api/  mock external API
airflow/dags/        daily pipeline + bootstrap DAG
dbt/                 staging, intermediate, marts, bi views, tests, macros
warehouse/sql/ddl/   star schema + audit DDL
infrastructure/      Dockerfiles, Postgres init script, Azure design
dashboards/powerbi/  Power BI connection guide and dashboard spec
docs/                pipeline design, data dictionary, deployment, roadmap
tests/               unit/, spark/, integration/
```

## Documentation

* [Pipeline design](docs/pipeline_design.md) · [Data dictionary](docs/data_dictionary.md) ·
  [Deployment](docs/deployment.md) · [Azure architecture](infrastructure/azure/architecture.md)
* [Power BI dashboard spec](dashboards/powerbi/dashboard_spec.md) · [Roadmap](docs/roadmap.md)

## Security

No secret has a default value in code. `.env` is gitignored, and `.env.example` contains placeholders only. The API
connects with a read-only role (`miop_reader`), with read-only sessions and a 15 s statement timeout. Driver PII is
minimised in Silver: CIN numbers become salted SHA-256 hashes, phone numbers are masked and birth dates are
reduced to the year.
