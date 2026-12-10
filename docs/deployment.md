# Deployment and operations (local Docker stack)

For the cloud target, see [infrastructure/azure/architecture.md](../infrastructure/azure/architecture.md).

## Requirements

| | Minimum |
|---|---|
| Docker | Docker Desktop 4.x / Engine 25+ with Compose v2 (Windows: WSL 2 backend) |
| Memory for Docker | 8 GB (12 GB recommended: Spark driver 3 GB + Airflow + Postgres) |
| Disk | ~6 GB for images, ~1 GB data. On Windows, keep the Docker disk image on a drive with free space |
| Free ports | 5433 (Postgres), 8080 (Airflow), 8000 (API), 8001 (mock source API) |

PostgreSQL is exposed on **5433**, so it can't conflict with a local PostgreSQL on 5432.

## 1. Configure secrets

```bash
cp .env.example .env
```

Replace every `change_me`. Any characters are allowed (the Airflow DB URL is built with URL-encoding). Generate the
random values with:

```bash
python -c "import base64,os,secrets;print('AIRFLOW_FERNET_KEY=' + base64.urlsafe_b64encode(os.urandom(32)).decode());print('AIRFLOW_WEBSERVER_SECRET_KEY=' + secrets.token_urlsafe(32));print('PII_HASH_SALT=' + secrets.token_urlsafe(32))"
```

`docker compose` refuses to start if a required variable is missing (`${VAR:?}` guards). The application refuses
to connect if a password is still `change_me`.

## 2. Build and start

```bash
docker compose up -d --build
docker compose ps        # postgres, airflow-webserver, airflow-scheduler, source-api, api: healthy
                         # airflow-init: exited (0)
```

On first start, the Postgres init script (`infrastructure/docker/postgres/init/01-init-databases.sh`) creates:

* the databases `industrial_ops` (warehouse) and `airflow` (metadata);
* the roles `miop_etl` (owner, ETL), `miop_reader` (read-only: API, Power BI) and the Airflow metadata user;
* the schemas `source_ops`, `staging_load`, `warehouse`, `audit`, `dbt_staging`, `dbt_intermediate`, `marts`, `bi`,
  with default read-only grants for `miop_reader`.

It only runs on an **empty** volume. To re-run it: `docker compose down -v` (**deletes all warehouse data**).

## 3. Run

```bash
X="docker compose exec airflow-scheduler"
$X airflow dags unpause miop_bootstrap_sources
$X airflow dags trigger miop_bootstrap_sources                       # generate + seed + validate (~2 min)
$X airflow dags unpause miop_daily_pipeline                         # also schedules 02:00 Casablanca
$X airflow dags trigger miop_daily_pipeline                         # ~20 min on the full dataset
$X airflow dags list-runs -d miop_daily_pipeline
$X airflow dags unpause miop_lake_maintenance                       # Sundays 05:00: Bronze retention + VACUUM
```

Preview lake housekeeping before enabling it: `$X python -m miop retention --dry-run` and
`$X python -m miop vacuum --dry-run` (run from `/opt/platform`).

Replay incremental extraction: trigger the bootstrap with `{"until": "2026-10-31"}`, run the daily DAG, then
trigger the bootstrap with `{"until": ""}` and run the daily DAG again. The second run extracts only the new
`source_ops` rows.

## 4. Verify

```bash
curl localhost:8000/health                      # {"status":"ok","database":"up",...}
curl localhost:8000/quality/report | head -c 400
docker compose exec postgres sh -c 'psql -U "$POSTGRES_USER" -d industrial_ops -c "select step, status, finished_at from audit.pipeline_runs order by finished_at desc limit 5"'
```

Outputs on disk: `data/{bronze,silver,gold}`, `data/_state/runs/*.json` (run metrics),
`quality/reports/quality_report_latest.{json,md}`, `quality/reports/notifications/`.

## 5. Tests in the container

```bash
# API_DB_USER / API_DB_PASSWORD must be exported in your shell (used by the read-only-role tests only).
# Git Bash on Windows: prefix with MSYS_NO_PATHCONV=1.
docker compose run --rm --no-deps -e API_DB_USER -e API_DB_PASSWORD \
  -v ./tests:/opt/platform/tests -v ./pyproject.toml:/opt/platform/pyproject.toml \
  -v ./airflow/dags:/opt/platform/airflow/dags \
  -v ./infrastructure/docker/airflow/run_tests.sh:/opt/platform/run_tests.sh \
  --entrypoint bash airflow-scheduler /opt/platform/run_tests.sh
```

Integration tests that reset `source_ops` only run with `MIOP_IT_ALLOW_RESET=1`. Set it in CI only, never against
data you want to keep.

## 6. Operations

| Situation | What to do |
|---|---|
| Quality gate failed | Read `quality/reports/quality_report_latest.md` (failed error checks are listed first). Fix the source or rule, then *Clear* the `quality_gate` task in Airflow; downstream tasks re-run. The warehouse was not touched. |
| Task failed on infrastructure (DB down, OOM) | Retries with back-off are automatic. Then `docker compose logs <service>` and the task log in the Airflow UI. |
| A source file was corrected | Drop it in the landing folder. File ingestion detects the new checksum, and Silver lets the new delivery supersede the old one. |
| Reprocess history after a rule change | Run the daily DAG again: Silver and Gold are full rebuilds from Bronze. |
| Change a secret | Edit `.env`, then `docker compose up -d` (and `ALTER ROLE ... PASSWORD` for an existing DB role). |
| Stop / remove | `docker compose down` keeps data; `docker compose down -v` also deletes the Postgres volume. |

## 7. Upgrades: version coupling to respect

* PySpark ↔ delta-spark: 3.5.x ↔ 3.2.x. The Airflow constraints pin PySpark, currently **3.5.4**.
* The Airflow image installs everything with the official constraints file. dbt lives in its own venv
  (conflicting dependencies).
* **Time-zone data must be the same version everywhere** (Java, pytz, tzdata). When you upgrade the base image,
  check it again:
  `docker compose exec airflow-scheduler python -c "import pytz,tzdata;print(pytz.OLSON_VERSION, tzdata.IANA_VERSION)"`.
