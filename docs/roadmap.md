# Roadmap

## Current capabilities

| Area | Capability |
|---|---|
| Sources | Six simulated source systems (ERP, HR, fuel-card provider, CMMS, telematics, TMS database) and an external REST API. Deterministic generation: the same seed gives byte-identical files on every platform. Injected defects and fuel-fraud cases are recorded in a ground-truth manifest. |
| Ingestion | Incremental and idempotent: checksum manifests for files, an `updated_at` watermark with look-back for PostgreSQL, a watermark with pagination and jittered retries for REST. Raw data and lineage metadata are preserved in Bronze. |
| Silver | Typed, standardised, UTC-normalised and PII-minimised data. Rule-based validation with a quarantine per dataset. A newer delivery supersedes the older one (per file, then per business key). |
| Gold | Star schema with deterministic surrogate keys and an Unknown member, fill-to-fill fuel consumption, fuel-anomaly detection (5 rules), monthly vehicle KPIs. |
| Quality | Quality gate before publication: schema contracts, PK/FK and domain rules, quarantine rates, completeness against injected defects, unexplained-reject detection, fraud-detection recall/precision. JSON/Markdown reports and an audit table. |
| Warehouse | PostgreSQL 16 star schema, loaded through a staging schema and one transactional upsert. |
| dbt | 32 models (staging → intermediate → marts → `bi` views) and 102 tests, including reconciliation tests. |
| Orchestration | Airflow 2.10 (LocalExecutor): a daily pipeline with parallel extraction, retries, a failure callback and an audit trail; a bootstrap DAG for the source systems; a weekly maintenance DAG. |
| Lake housekeeping | Bronze retention: a file delivery superseded by a newer delivery of the same file is deleted after `BRONZE_RETENTION_DAYS` (30); the latest delivery of every file and all incremental (PostgreSQL, REST) parts are kept. Delta `VACUUM` on Silver and Gold (168 h). Both have a dry-run mode and write a run report. |
| Serving | FastAPI analytics API on a read-only role; Power BI semantic views with business captions. |
| Delivery | Docker Compose stack, GitHub Actions CI (lint, unit, dbt parse, DAG import, PySpark, PostgreSQL integration). |

Reference figures for the full synthetic dataset (one year, 560 vehicles): about 105 k fuel transactions, 1 M telemetry
pings and 140 k operations. A complete daily run takes about 20 minutes on a single machine (Spark in local mode).

## Known limitations

* **Full rebuilds.** Silver and Gold are rebuilt from Bronze on every run, which takes about 12 minutes on the
  telemetry volume in local mode. The cost grows with history.
* **Incremental Bronze is never compacted.** Retention covers superseded file deliveries only. PostgreSQL and REST
  parts accumulate one small file per run; there is no compaction of small files yet.
* **No Power BI report file.** The `bi` views and the [dashboard specification](../dashboards/powerbi/dashboard_spec.md)
  are provided; the `.pbix` is not.
* **Azure is a design only.** The [target architecture](../infrastructure/azure/architecture.md) is not provisioned
  and has no infrastructure-as-code.
* **Approximate holiday calendar.** The dates of Islamic holidays and Ramadan follow the lunar calendar and are
  approximations in `dim_date`.
* **Single-node orchestration.** LocalExecutor with one scheduler: no horizontal scaling and no high availability.
* **Time-zone data coupling.** Correct UTC conversion of Africa/Casablanca times requires the same IANA release in
  Java, pytz and tzdata (currently 2026f). Base-image upgrades must keep them aligned.

## Next steps

| Priority | Item | Outline |
|---|---|---|
| 1 | Incremental Silver/Gold | Process only the Bronze partitions ingested since the last run; Delta `MERGE` into Silver; recompute only the affected Gold partitions (vehicle × month). |
| 2 | Bronze compaction | Compact the small incremental Bronze parts (PostgreSQL, REST) by ingestion month; a lifecycle policy on cloud storage. |
| 2 | Infrastructure as code for Azure | Bicep or Terraform for ADLS Gen2, PostgreSQL Flexible Server, Key Vault, Container Apps and Databricks jobs; a CI deploy job using OIDC. |
| 2 | Holiday calendar from a reference source | Load official Moroccan public-holiday dates instead of computed approximations. |
| 2 | Power BI report | Build the report from the specification; incremental refresh on `date_key`. |
| 3 | Observability | Export run and quality metrics to a metrics backend; freshness and volume anomaly alerts; data lineage (OpenLineage). |
| 3 | Data contracts | Versioned schema contracts shared with the source teams, checked at ingestion time. |
| 3 | Streaming telemetry | Ingest telematics from a message broker (Event Hubs / Kafka) with Structured Streaming into Bronze. |
