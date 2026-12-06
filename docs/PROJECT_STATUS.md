# Project Status — Moroccan Industrial Operations Data Platform

_Last updated: 2026-12-06 21:45 UTC — full stack running in Docker; daily pipeline green end-to-end on the full dataset_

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
| Host | Windows 11, 12 cores, 24 GB RAM; Docker Desktop 29.10.1 (WSL 2), Docker disk image on **D:\DockerData** |
| Python | 3.11 via `uv` (`.venv`); cache `UV_CACHE_DIR=D:\uv-cache` |
| Database | PostgreSQL 16 **container**, host port **5433** (local PG 13 on 5432 untouched) |
| Spark / Airflow | only inside the Airflow image: Java 17.0.21, PySpark 3.5.4, Delta 3.2.1, Airflow 2.10.5, dbt 1.8.9 |
| Time zones | IANA **2026f** everywhere (Java, pytz 2026.6, tzdata 2026.6, `PYTHONTZPATH=""`) — verified equal in the container |
| Scratch / logs | inside the project on D: (`.tmp/`, `data/_tmp/spark`), never `C:\...\Temp` |

## Component checklist

| # | Component | Status | Evidence |
|---|---|---|---|
| 1 | Project structure, `pyproject.toml`, `uv.lock`, Ruff, pytest config | ✅ | `ruff check` + `ruff format --check` clean |
| 2 | Config (env-driven, no secret defaults) + structured logging | ✅ | logging respects host handlers (regression test after the Airflow SIGKILL bug) |
| 3 | `.env.example`, `.gitignore`, `.gitattributes`, `.dockerignore` | ✅ | placeholders only; `.env` gitignored |
| 4 | Synthetic data generators (fixed seed, **byte-identical output on every platform**) | ✅ | 560 vehicles, 724 drivers, 105,075 raw fuel tx, 992,138 pings, 140,435 operations, 3,152 work orders; 2 regenerations in the container: 0/478 files differ; unit test for byte identity |
| 5 | Source integrity validation | ✅ | `validate_sources` task: ALL CHECKS PASSED (incl. new work-order cost check) |
| 6 | Docker Compose stack | ✅ | all 5 services healthy, `airflow-init` exit 0 |
| 7 | Airflow image (Java 17, PySpark, Delta jars, dbt venv, tz 2026f) | ✅ | built; toolchain + tz versions verified in the container |
| 8 | Postgres init script (2 DBs, least-privilege roles, 8 schemas) | ✅ | executed on first start; DBs, roles, schemas verified |
| 9 | Mock external REST API | ✅ | healthy in compose; used by every pipeline run |
| 10 | File ingestion → Bronze (CSV, JSON, JSONL.gz; checksum idempotency) | ✅ | pipeline runs; unchanged files skipped, changed files re-delivered |
| 11 | REST ingestion (pagination, retries, watermark) | ✅ | unit tests (injected 503s) + every pipeline run |
| 12 | PostgreSQL source + incremental extraction (`updated_at` watermark) | ✅ | seed 140,435 / 850 rows = CSV; `extract_db` in each run; integration test for incremental extraction exists but is opt-in (resets data) |
| 13 | Silver (rules, quarantine, PII, UTC, delivery supersession) | ✅ | full data: rejects == injected defects for every dataset (see below); Spark test |
| 14 | Gold (star schema, fill-to-fill consumption, anomalies, KPIs) | ✅ | 11 tables; fraud recall 6/6, precision 6/6; Spark test |
| 15 | Quality suite + report + gate | ✅ | 58/58 checks pass on `manual_clean_2`; earlier runs showed the warnings working (quarantine-rate warnings caught 2 real bugs) |
| 16 | Warehouse DDL + transactional load | ✅ | `load_warehouse` success; warehouse row counts = Gold/Silver counts |
| 17 | dbt (staging → marts → `bi`) | ✅ | `dbt build`: PASS=134 (32 models, 102 tests) WARN=0 ERROR=0 |
| 18 | Airflow DAGs | ✅ | bootstrap ×5 and daily ×4 runs green; DagBag tests 3/3 in the image; `manual_clean_2` all 12 tasks first attempt |
| 19 | Analytics FastAPI | ✅ | 16 unit tests (fake DB) + all endpoints 200/404/422 against the real warehouse; integration `/health` test |
| 20 | Spark tests | ✅ | 4/4 in the Airflow image (end-to-end on a generated small lake) |
| 21 | Integration tests (PostgreSQL) | 🟡 | 2/2 non-destructive pass in the image; 2 destructive tests (reset `source_ops`) **not run locally** by design (`MIOP_IT_ALLOW_RESET=1`, CI only) |
| 22 | GitHub Actions CI | 🟡 | workflow file; the owner reports a CI fix pushed (`pytest_configure` creates the `--basetemp` parent). Spark / integration CI jobs not observed by me |
| 23 | Power BI views + dashboard spec | 🟡 | `bi` views built and tested by dbt; spec in `dashboards/powerbi/`; **no PBIX built** (manual step) |
| 24 | Azure architecture | 🟡 | design document only, nothing provisioned |
| 25 | Docs: README, interview guide, pipeline design, data dictionary (generated from the live catalogue), deployment | ✅ | `README.md`, `docs/` |

## Verified run (2026-12-06, `manual_clean_2`, full dataset)

| Task | State | Duration |
|---|---|---|
| check_source_availability | success | 6 s |
| bronze_ingestion.extract_files / extract_api / extract_db (parallel) | success | 24 s / 4 s / 4 s |
| validate_bronze | success | 1 s |
| silver_transform | success | 7 min |
| gold_transform | success | 4 min 41 s |
| quality_gate | success | 3 min |
| load_warehouse | success | 2 min 13 s |
| dbt_build | success | 18 s |
| publish_quality_report | success | 2 min 55 s |
| notify_completion | success | 2 s |

Silver rejects vs injected defects:

| Dataset | Input | Valid | Rejected | Injected (blocking) |
|---|---|---|---|---|
| fuel_transactions | 105,075 | 104,353 | 722 (0.69 %) | 722 (+3,501 recoverable: fixed, not rejected) |
| maintenance_work_orders | 3,152 | 3,107 | 45 (1.43 %) | 45 |
| telemetry_pings | 992,138 | 988,082 | 4,056 (0.41 %) | 4,056 |
| operations | 140,435 | 140,297 | 138 (0.10 %) | 138 |
| master data, assignments, prices, weather | — | 100 % | 0 | 0 |

## Test results (latest)

```
host   ruff check / format --check               -> clean
host   pytest -m "not spark and not integration" -> 44 passed, 1 skipped (DAG tests need Airflow)
image  tests/spark                               -> 4 passed
image  tests/unit/test_dags.py                   -> 3 passed
image  tests/integration                         -> 2 passed, 2 skipped (destructive, CI only)
image  dbt build                                 -> PASS=134 WARN=0 ERROR=0
image  validate-sources (full data)              -> ALL CHECKS PASSED
```

## Bugs found by running the system (all fixed, each with a regression test or check)

1. pyspark 3.5.3 vs Airflow constraint 3.5.4 → image build failed. Aligned everything to 3.5.4.
2. Airflow DB password with `@` broke the SQLAlchemy URL → `SQL_ALCHEMY_CONN_CMD` with URL-encoding.
3. Delta rejects `overwriteSchema` with dynamic partition overwrite → explicit static overwrite.
4. Library logging hijacked the root logger → infinite loop inside Airflow Python tasks (SIGKILL).
5. Generator rounded labour hours after computing totals → 320 valid work orders quarantined.
6. Generator output depended on the platform (CRLF on Windows, gzip mtime) → a regeneration re-ingested everything.
7. Re-delivered records: the oldest version won and newer ones were quarantined → latest delivery supersedes (per file, then per key).
8. Time-zone database skew (Java 2026f vs pytz 2025a vs Debian 2024b) → one release everywhere.
9. Report files created 0600 → the API (other uid) got a PermissionError → 0644 + audit-table fallback.

## Known limitations / decisions

* **Destructive integration tests** (`source_ops` reset, incremental replay) were not run locally, to keep the
  seeded data; they run only with `MIOP_IT_ALLOW_RESET=1`. The incremental DB path *is* exercised by every
  pipeline run.
* **CI**: the workflow exists; I have not observed its Spark, DagBag or integration jobs running on GitHub.
* **No Power BI file**: the views and the spec are delivered; building the report is manual.
* **Azure**: design only.
* **Silver/Gold are full rebuilds** (~12 min on 1 M telemetry rows in local mode). Next step: incremental MERGE by partition.
* **Bronze keeps every delivery**: the regenerations of 2026-12-06 left several versions of the raw files (Silver uses only
  the latest). There is no retention/compaction job yet.
* **Schedule shift after the time-zone fix**: with 2026f, "02:00 Africa/Casablanca" is 02:00 UTC, not 01:00. On the
  first scheduler start after the image change, Airflow created a new scheduled run (`scheduled__2026-12-05T02:00`),
  which succeeded. Expected, but worth knowing when time-zone data changes.
* **Islamic holidays and Ramadan 2026** dates are approximations (lunar calendar).
* Telemetry raw data spans **450 daily folders**: the injected clock-error defect dates some pings two years ahead
  (quarantined as `future_timestamp`).
* **PySpark does not run on the Windows host** (no winutils, Java 23, the space in the path); it runs in the Airflow image only.
* **Disk C:** free space fell from 14.8 to ~9.7 GB during the session while every project, Docker, pagefile and uv
  write was on D:. The cause was not identified (probably Windows itself). Worth watching.
* **Test container needs the reader credentials** (`-e API_DB_USER -e API_DB_PASSWORD`): the scheduler deliberately
  doesn't hold them (least privilege).
* **Source layout**: a single `src/miop/<component>` package instead of top-level `api/`, `ingestion/`, ... folders (avoids
  import collisions, one installable package).
