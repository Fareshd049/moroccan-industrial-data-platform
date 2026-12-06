# Interview guide — Moroccan Industrial Operations Data Platform

How to present this project in 2, 5 or 15 minutes, followed by the questions it invites and honest answers.

## 30-second pitch

> "I built an end-to-end data platform for a fictional Moroccan industrial group with 560 trucks and machines.
> Six simulated source systems feed a Bronze/Silver/Gold lakehouse in PySpark and Delta Lake. The data goes on to a
> PostgreSQL star schema, dbt marts and a FastAPI analytics API, all orchestrated by Airflow in Docker. The
> generator injects known defects and hidden fuel-fraud cases, so I can *measure* the pipeline: Silver catches every
> injected defect, and the fraud detector finds 6 of 6 fraud vehicles with no false positives."

## 5-minute walkthrough (follow the diagram in the README)

1. **Sources (why synthetic?)** The data comes from a day-by-day fleet simulation with a fixed seed, real Moroccan
   sites, fuel prices on the 1st and 16th of each month, Ramadan and holidays. Because I know the ground truth,
   quality is testable: there is a manifest of every injected defect and every fraud case.
2. **Ingestion → Bronze.** Each source type uses the incremental pattern that suits it:
   * files: a checksum manifest, so re-running is a no-op;
   * REST: an inclusive watermark plus retries with jittered back-off;
   * Postgres: an `updated_at` high-water mark with a look-back window.

   Bronze keeps the raw text and adds lineage columns (`_batch_id`, `_ingested_at`, `_record_hash`, ...).
3. **Silver.** Typing, UTC conversion, PII hashing and rule-based validation. Each rejected row carries the
   first rule it failed and goes to a quarantine table. Nothing is silently dropped.
4. **Gold.** Star schema with deterministic surrogate keys, fill-to-fill fuel consumption, anomaly detection
   (rolling 10-fill consumption vs the vehicle's own median) and monthly vehicle KPIs.
5. **Quality gate → warehouse → dbt.** Error-severity checks block publication. The load is a single
   transactional upsert. dbt builds marts and `bi` views and adds 102 tests, including reconciliation tests.
6. **Serving.** FastAPI on a read-only role; Power BI on the `bi` schema.

## Key design decisions (and the trade-off behind each)

| Decision | Why | Trade-off accepted |
|---|---|---|
| Spark in local mode inside the Airflow image | Real Spark code, no cluster to run on a laptop | One JVM per task, so ~4–5 min Silver / Gold on 1M telemetry rows |
| Delta Lake for Silver/Gold | Atomic overwrite, schema enforcement, time travel | Version-coupled to Spark (3.2.1 ↔ 3.5.x); `LAKE_USE_DELTA=false` falls back to Parquet |
| Full rebuild of Silver/Gold from Bronze | Simple, idempotent, reprocessable after a rule change | Cost grows with history; next step is incremental MERGE by partition |
| Quarantine instead of drop | Auditable; quarantine rate is itself a KPI | Extra storage |
| Warnings vs errors in the quality gate | Real data drifts: block only on what makes numbers wrong | A warning can be ignored, so they are listed by name in the report |
| dbt *after* the Spark warehouse load | Spark handles heavy volumes; dbt holds SQL business logic, tests and docs | Two transformation tools to explain |
| LocalExecutor, no Celery/Redis | Fits on one machine | No horizontal scaling (the Azure design covers that) |

## Real problems found while running it (best interview material)

Each of these happened while getting the first Docker run to pass. Each one shows a debugging method, not just a fix.

1. **Airflow could not reach its database: "could not translate host name".** The password contained an `@`,
   and docker-compose built the SQLAlchemy URL by plain string interpolation. *Fix:* build the URL at runtime with
   URL-encoded credentials (`SQL_ALCHEMY_CONN_CMD`). The password was not changed, because the next special character would break it again.
2. **Delta `DELTA_OVERWRITE_SCHEMA_WITH_DYNAMIC_PARTITION_OVERWRITE`.** A global `partitionOverwriteMode=dynamic`
   clashed with `overwriteSchema`. *Fix:* every lake write is a full refresh, so make static overwrite explicit
   per write instead of toggling global session state.
3. **A Python task killed by SIGKILL with no output.** Our logging library replaced the root logger's handlers with
   a stdout handler. Inside an Airflow task, stdout is redirected *into* logging, which created an endless loop.
   *Found by:* `airflow tasks test` succeeded where the scheduler failed, so the difference had to be the runtime,
   not the code. *Fix:* a library never takes over logging that its host process has already configured, plus a regression test.
4. **320 valid work orders quarantined.** The generator rounded labour hours *after* computing the invoice total,
   so totals were off by up to 1.75 MAD against a 1 MAD tolerance. The quality report flagged it as a warning
   (11.6% quarantine rate). *Fix:* correct the generator, and add the same rule to source validation. The rule was
   right, so it stays as it is rather than being loosened to hide the problem.
5. **A regeneration re-ingested every file.** A fixed seed gives identical *values*, not identical *bytes*:
   Windows writes CRLF, Linux writes LF, and gzip headers contain the write time. *Fix:* always write LF and use `mtime=0`,
   plus a byte-identity test.
6. **Re-delivered records were quarantined as duplicates.** That exposed a semantic bug: the oldest version won,
   so corrections never reached Silver. *Fix:* the latest delivery supersedes the previous one, first per file
   and then per business key. Only duplicates *within* one delivery are quarantined.
7. **Python and Java disagreed on Moroccan time by one hour.** IANA tzdata 2026f moves Morocco to UTC+0 from
   2026-09-20. Java had 2026f, but Airflow's constraints pinned pytz/tzdata to 2025a, and Debian's zoneinfo was 2024b.
   *Fix:* one time-zone database version across every layer, checked in the container (pytz = zoneinfo = Java).

## Questions you will likely get

**Why Bronze / Silver / Gold and not straight into the warehouse?**
Bronze is the replayable record of what each source actually sent. When a rule changes, Silver and Gold are
rebuilt from Bronze without calling any source again. Problem 6 above was fixed this way, with no re-extraction.

**How is ingestion idempotent?**
Files: SHA-256 of each file in a state manifest, and part names derived from the checksum. DB and API:
watermarks are only advanced after Bronze is written (write first, then commit the state), and writes are atomic (tmp file + rename).

**How do you handle late or corrected data?**
DB: the `updated_at` watermark with a 1 h look-back, then `latest_per_key` in Silver. Files: a newer delivery of the same
file, or of the same business key, supersedes the older one. dbt incremental marts reprocess a 31-day window.

**How do you detect fuel fraud?**
For each fill, consumption is litres over the distance since the previous fill (fill-to-fill). A rolling 10-fill mean is
compared with the vehicle's *own* median. Sustained ratios above 1.25 are flagged, and a vehicle is suspicious after 3 or
more flags. Comparing a vehicle with itself removes the differences between vehicle types. Measured against the ground truth: recall 6/6, precision 6/6.

**What would you change for production / Azure?**
See [infrastructure/azure/architecture.md](../infrastructure/azure/architecture.md):
* ADLS Gen2 + Databricks, or Synapse Spark, for the lake;
* ADF or managed Airflow for orchestration;
* Azure Database for PostgreSQL;
* Key Vault for secrets, managed identities, Private Endpoints;
* Monitor alerts on the audit tables.

**How do you test a data pipeline?**
Unit tests for logic, using a fake DB for the API. Spark tests on a small generated lake. Integration tests against real
Postgres. dbt tests on the models. A runtime quality gate on every run. And ground-truth tests: did Silver catch
every injected defect?

**What are the limitations?**
They're listed honestly in [PROJECT_STATUS.md](PROJECT_STATUS.md#known-limitations--decisions).

## Questions to ask yourself before the interview

* Why does the API use a different database role than the ETL? (least privilege; Power BI shares it)
* What happens if the quality gate fails at 02:00? (no load, `audit.pipeline_runs` row, notification; yesterday's
  marts stay intact because publication is transactional)
* Why are surrogate keys hashes and not sequences? (deterministic across full rebuilds; no lookup table)
* Why is `-1` the unknown member? (facts never lose rows to an inner join; unknowns stay countable)
