# Project Status — Moroccan Industrial Operations Data Platform

_Last updated: 2026-12-06 (all pipeline code written; Spark/DB/Airflow execution waits for Docker)_

Legend: ✅ IMPLEMENTED AND TESTED · 🟡 IMPLEMENTED BUT NOT FULLY TESTED · 🟠 PARTIALLY IMPLEMENTED · ⬜ NOT IMPLEMENTED

## Key decisions (set by the project owner — must survive context compaction)

1. **Ignore the local PostgreSQL 13** (Windows service on port 5432 — never touch it).
   Use a **PostgreSQL 16 container** in docker-compose on **host port 5433**, one instance with two
   databases: **`industrial_ops`** (operational source schema + warehouse + dbt marts) and **`airflow`** (metadata),
   created by `infrastructure/docker/postgres/init/01-init-databases.sh`.
2. **Docker Desktop with the WSL 2 backend** (being installed by the owner). **No database is touched until
   the owner confirms Docker works** (`docker run hello-world`).
3. **Airflow runs in Docker only**: **LocalExecutor** (no Celery, no Redis), webserver + scheduler,
   **custom image with OpenJDK 17 + PySpark** (`infrastructure/docker/airflow/Dockerfile`).
4. **PySpark in local mode inside the Airflow container** (no separate Spark cluster).
   **Try Delta Lake** (delta-spark 3.2.1 for Spark 3.5.4); **fall back to Parquet** if incompatible and document it
   (`LAKE_USE_DELTA` switch).
5. **Secrets**: `.env.example` holds placeholders only; `.env` is gitignored; the owner fills in passwords.
   Never hardcode or print secrets.
6. **Git**: the owner performs all Git operations. Never commit, push, branch or open PRs — only suggest messages.

## Environment facts

| Item | Value |
|---|---|
| Host | Windows 11, 12 cores, 24 GB RAM |
| Python | 3.11 via `uv` (`.venv`), deps pinned to the Airflow 2.10.5 / py3.11 constraints |
| Database | PostgreSQL 16 **container**, host port **5433** (local PG 13 on 5432 is not used) |
| Spark / Airflow | Run **only inside Docker** (host has Java 23, Airflow does not run on Windows) |
| Docker | Docker Desktop being installed by the project owner — DB / Spark / Airflow testing is blocked until then |

## Component checklist

| # | Component | Status | Evidence / notes |
|---|---|---|---|
| 1 | Project structure, `pyproject.toml`, `uv.lock`, Ruff, pytest config | ✅ | `ruff check` + `ruff format --check` clean |
| 2 | Config (env-driven, no secret defaults) + JSON structured logging | ✅ | used by every module |
| 3 | `.env.example`, `.gitignore`, `.gitattributes`, `.dockerignore` | ✅ | `.env` gitignored, placeholders only |
| 4 | Synthetic data generators (fixed seed, day-by-day simulation) | ✅ | 560 vehicles, 724 drivers, 104,657 clean fuel tx, 992k telemetry pings, 140k operations, 3,152 work orders |
| 5 | Source integrity validation (PK / FK / invariants vs injected defects) | ✅ | `miop validate-sources` → 31/31 checks PASS on full data |
| 6 | Generator unit tests (determinism, FK, GPS, amounts) | ✅ | `tests/unit/test_generators.py` (8 tests) |
| 7 | Docker Compose (PG16, Airflow webserver+scheduler LocalExecutor, source API, analytics API) | 🟡 | YAML parsed & structure checked; **not run yet (no Docker)** |
| 8 | Airflow image (OpenJDK 17, PySpark 3.5.4, Delta 3.2.1 jars, dbt venv) | 🟡 | Dockerfile written; build not yet executed |
| 9 | Postgres init script (2 DBs, 3 least-privilege roles, schemas, grants) | 🟡 | LF endings verified; not yet executed |
| 10 | Mock external REST API (fuel prices, weather, pagination, failure injection) | ✅ | tested via TestClient + live uvicorn run |
| 11 | CSV ingestion → Bronze (schema contract, metadata, checksum idempotency) | ✅ | full data: 1.1M rows / 17 s; rerun skips 477/477 files |
| 12 | JSON / JSON-lines ingestion → Bronze (raw payload preserved) | ✅ | maintenance (3,152) + telemetry (992,138) |
| 13 | REST ingestion (pagination, retries w/ jittered back-off, watermark) | ✅ | live run with 30 % injected HTTP 503 → all rows ingested |
| 14 | Duplicate detection at ingestion | ✅ | detected exactly the injected duplicates (418 fuel / 2,967 telemetry) |
| 15 | PostgreSQL source schema + seed (`source_ops`) + incremental extraction | 🟡 | code written; **waits for Docker** (no DB touched yet) |
| 16 | Silver layer (PySpark, Delta Lake; rules, quarantine, PII hashing, UTC) | 🟡 | code complete + lint clean; **Spark cannot run on the Windows host** (no winutils, Java 23) → runs in the Airflow image |
| 17 | Gold layer (star dims/facts, fill-to-fill consumption, fuel anomalies, monthly KPIs) | 🟡 | code complete; runs in Docker |
| 18 | Warehouse star schema DDL + load (JDBC staging → transactional upsert) | 🟡 | DDL + loader written; waits for Docker |
| 19 | dbt project (staging → intermediate → marts → `bi` views, 102 tests) | 🟡 | `dbt parse` OK (32 models, 102 tests, 13 sources); `dbt build` waits for Docker |
| 20 | Airflow DAGs (daily pipeline + manual bootstrap) | 🟡 | written; DagBag test in `tests/unit/test_dags.py` (skips on host, runs in the Airflow image / CI) |
| 21 | Data quality suite + JSON/Markdown report + gate | 🟡 | written; needs Silver/Gold data (Docker) |
| 22 | Analytics FastAPI (6 required endpoints + `/fuel/anomalies`) | 🟡 | 15 unit tests with a fake DB (routing, 422 validation, 404, 503, bind params); not yet run against Postgres |
| 23 | Spark + integration tests | 🟡 | `tests/spark` (4, end-to-end Bronze→Silver→Gold→quality, no DB) and `tests/integration` (4, PG); written, collected, **not run yet** (Spark/DB need Docker). DB-modifying tests opt-in via `MIOP_IT_ALLOW_RESET=1` (CI only) |
| 24 | GitHub Actions CI (local file only, never pushed) | 🟡 | `.github/workflows/ci.yml`: lint+unit, spark (Java 17), dbt parse, Airflow DagBag, integration with a PG16 service; YAML parses; not executed |
| 25 | Power BI views + dashboard spec | ⬜ | |
| 26 | Azure architecture doc | ⬜ | |
| 27 | README, data dictionary, pipeline design, deployment, interview guide | ⬜ | |

## Test results (latest)

```
pytest tests       ->  33 passed, 1 skipped (DAG tests: Airflow not on host)
dbt parse          ->  OK (32 models, 102 tests, 13 sources)
ruff check         ->  All checks passed
miop validate-sources (full data) -> ALL CHECKS PASSED (31/31)
```

## Known limitations / decisions

* **Source layout:** `src/miop/<component>` single package instead of top-level `api/`, `ingestion/`…
  folders, to avoid import-name collisions (e.g. a top-level `api` package) and keep one installable package.
* **Islamic holidays & Ramadan 2026** dates are approximations (lunar calendar).
* Telemetry raw data spans **450 daily folders**, not 365: the injected "device clock error"
  defect produces pings dated two years in the future (quarantined in Silver).
* Bronze is larger than raw (160 MB vs 58 MB) mainly because of the 64-char SHA-256 lineage hash per row.
* **PySpark is not executed on the Windows host** (Hadoop NativeIO needs winutils, host Java 23 breaks Arrow,
  Spark launcher breaks on the space in the project path). By design it runs only inside the Airflow image (Java 17).
