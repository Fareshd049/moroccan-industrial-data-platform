# Pipeline design

How data moves from the source systems to the API, and the rules applied at each step.
For the tables and columns, see the [data dictionary](data_dictionary.md).

## 1. Sources

| Source system | Format / channel | Cadence | Bronze dataset |
|---|---|---|---|
| ERP | CSV full snapshots: departments, locations, vehicles | daily file drop | `erp/*` |
| HR system | CSV full snapshot: drivers (contains PII) | daily file drop | `hr_system/drivers` |
| Fuel-card provider | CSV, one file per month, French/Moroccan formatting (decimal commas, product labels) | monthly | `fuel_card_provider/fuel_transactions` |
| CMMS | JSON document per month (work orders with nested parts) | monthly | `cmms/maintenance_work_orders` |
| Telematics | gzip JSON lines, one file per UTC day, nested position/engine | daily | `telematics/telemetry_pings` |
| TMS (PostgreSQL `source_ops`) | tables `operations`, `driver_assignments` with `updated_at` | continuous | `tms_postgres/*` |
| Price publisher / weather (REST) | paginated JSON API | 1st & 16th / daily | `fuel_price_publisher/*`, `weather_provider/*` |

The generator injects known defects (duplicates, missing or unknown keys, negative quantities, invalid timestamps,
out-of-tank quantities, bad GPS, future timestamps, ...) and hidden fuel-fraud cases. It records them in
`data/sources/_generation_manifest.json`, which the quality suite uses as ground truth.

## 2. Bronze: ingest everything, change nothing

* The raw text and payload are kept as they arrived (CSV values as strings, JSON as `raw_payload`).
* Lineage columns are added: `_batch_id`, `_ingested_at`, `_source_system`, `_source_name`, `_source_format`,
  `_record_hash` (SHA-256), `_is_duplicate_in_batch`.
* Partitioned by `ingestion_date=`. Part files are named after the source checksum, and written atomically (tmp file + rename).

**Incremental strategy per source**

| Channel | Mechanism | Re-run behaviour |
|---|---|---|
| Files | SHA-256 manifest in `data/_state/ingestion/` | unchanged file → skipped; changed file → new delivery |
| REST | inclusive watermark on the business date, overlap re-read; retries with exponential back-off + full jitter on 429/5xx | boundary rows re-read, de-duplicated in Silver |
| PostgreSQL | `updated_at` high-water mark minus 1 h look-back, named server-side cursor, `row_to_json` | look-back rows re-read, latest version wins in Silver |

State (manifest or watermark) is committed **after** Bronze is written. A crash between the two causes a re-read,
never a gap.

## 3. Silver: clean, conform, validate

Silver is a full rebuild from Bronze. It's idempotent, and it reprocesses history when a rule changes. Writes are a
static Delta overwrite, so they're atomic.

**Version resolution (before validation)**

| Feed type | Rule |
|---|---|
| Master-data snapshots | latest snapshot only (`latest_snapshot`) |
| CDC tables (TMS) | latest `updated_at` per primary key (`latest_per_key`) |
| File event feeds (fuel, CMMS, telematics) | a newer delivery of the **same file** replaces the previous one; then the newest delivery per **business key** wins (corrections); duplicates **within** one delivery are quarantined |

**Conformance**
* Timestamps: Africa/Casablanca local time is converted to UTC with `to_utc_timestamp`, and the local time is kept as well.
  Unparseable values become NULL and are rejected (`timeParserPolicy=CORRECTED`).
* Standardisation: decimal commas, fuel product labels (gasoil / diesel / sans plomb / essence → canonical),
  upper-cased IDs, whitespace.
* PII: CIN becomes a salted SHA-256 hash, the phone number is masked (`+2126****1234`), and the birth date becomes the birth year.
* Enrichment: department, vehicle category, station city/region, assigned-driver flag, fuel-type mismatch.

**Validation**: each row gets `_reject_reason`, the *first* failing rule (a NULL condition counts as a pass).
Rejected rows go to `silver/quarantine/<dataset>` with their raw columns. Examples for fuel, in order:
`missing_transaction_id, duplicate_transaction_id, invalid_timestamp, missing_vehicle_id, unknown_vehicle_id,
unknown_driver_id, unknown_station_id, non_positive_quantity, quantity_exceeds_tank (>105 % of tank),
invalid_fuel_type, amount_mismatch`.

Recoverable formatting issues (decimal commas, label variants) are fixed, not rejected. Rejecting them would
remove litres but keep kilometres, which makes vehicles look more efficient than they are and hides fraud.

## 4. Gold: star schema, KPIs, anomalies

* **Surrogate keys**: `abs(xxhash64(natural key))`. They're deterministic across full rebuilds, with no key-map table.
  `-1` is the Unknown member, so facts never lose rows.
* **Fill-to-fill consumption**: per vehicle and in time order, litres / km since the previous fill
  (L/100 km, road) or litres / engine hours (L/h, equipment).
* **Fuel anomalies** (`fuel_anomalies`, one row per transaction × type):

| Type | Rule | Severity |
|---|---|---|
| `odometer_regression` | odometer lower than at the previous fill | high |
| `impossible_consumption` | consumption > 3× or < 0.3× the nominal value | high |
| `sustained_overconsumption` | rolling 10-fill consumption (≥ 5 fills) > 1.25 × the vehicle's **own** median | medium |
| `unassigned_driver` | driver is not the vehicle's assigned driver that day | low |
| `night_refuel` | local hour between 00:00 and 04:59 | low |

  A vehicle with ≥ 3 `sustained_overconsumption` fills is a fraud suspect. Comparing a vehicle with its own
  median cancels out the differences between vehicle types, loads and terrain.
* **Monthly vehicle KPIs**: operating days, downtime days, utilisation = operating days / available days,
  availability, distance, engine hours, fuel, cost, breakdowns, anomalous transactions.

## 5. Quality gate

`miop quality` runs the suite on Silver and Gold before anything is published:

| Family | Severity | Example |
|---|---|---|
| Schema contracts | error | expected columns and types of every Silver/Gold table |
| Silver/Gold rules | error | PK unique, FK valid, no unknown-member keys, quantity > 0 |
| Quarantine rate | warn | > 2 % per table |
| Detection completeness | warn | rejects ≥ injected defects, per defect type |
| Unexplained rejects | warn | a reject reason with no injected defect behind it (e.g. an over-strict rule) |
| Fraud detection | warn | recall and precision against the hidden fraud cases |

Any **error** fails the task, so nothing is loaded and yesterday's warehouse stays intact. **Warnings** are reported
by name in `quality/reports/quality_report_latest.{json,md}` and in `audit.data_quality_results`.

## 6. Warehouse load and dbt

* Spark writes every Gold table through JDBC into `staging_load`. **One PostgreSQL transaction** then deletes stale rows
  (in reverse FK order), upserts with `INSERT ... ON CONFLICT`, and runs `ANALYZE`. Readers see either the old or
  the new state, never a mix. Row counts are checked against Gold.
* dbt (`dbt build`): staging views → intermediate → marts (2 incremental `delete+insert` models with a 31-day
  look-back) → `bi` views with business captions for Power BI. Its 102 tests include generic tests, custom ones
  (`value_between`, `unique_combination`, `not_empty`) and singular reconciliation tests (mart spend = fact spend,
  fleet total = sum of departments, amount = quantity × price, no refuel during workshop downtime).

## 7. Orchestration

`miop_daily_pipeline` runs at 02:00 Africa/Casablanca, with catchup off and `max_active_runs=1`. Retries use
exponential back-off, except the quality gate, which has none: a data problem doesn't fix itself by retrying.
A failure callback writes `audit.pipeline_runs` and sends a notification (log + JSON file + optional webhook).
The three extractions run in parallel. Every heavy step is a `python -m miop <step>` command, so it can also run
by hand.

`miop_lake_maintenance` runs on Sundays at 05:00 Africa/Casablanca, well after the daily run:
`bronze_retention → delta_vacuum`.

* Bronze retention (`miop retention`) deletes a file-source part only if a newer delivery of the same source file
  exists **and** it was ingested more than `BRONZE_RETENTION_DAYS` (default 30) ago. Silver already reads only the
  newest delivery of each file, so the result of Silver does not change. Parts holding more than one delivery are
  left alone. PostgreSQL and REST parts are never pruned: each one holds different rows, not a re-delivery.
* Delta `VACUUM` (`miop vacuum`) removes Silver and Gold data files no longer referenced by the Delta log and older
  than `DELTA_VACUUM_RETENTION_HOURS` (default 168, Delta's own safety minimum; time travel is limited to that
  window).
* Both commands accept `--dry-run`. Retention writes `data/_state/runs/bronze_retention_<ts>.json`.

`miop_bootstrap_sources` (manual): generate sources → seed `source_ops` (optionally `until=` a date, to replay
incremental extraction) → validate sources.

## 8. Serving

FastAPI connects as `miop_reader` (`SELECT` only), with read-only sessions, a 15 s `statement_timeout`, a
connection pool, input validation (422) and bind parameters only. It runs on the dbt marts. Endpoints: `/health`,
`/fleet/summary`, `/fuel/consumption`, `/fuel/anomalies`, `/vehicles/{id}/performance`, `/maintenance/summary`,
`/quality/report`.

## 9. Time zones

Every layer uses the **IANA 2026f** time-zone database: Java 17.0.21, pytz/tzdata 2026.6 and
`PYTHONTZPATH=""` in the image. 2026f moves Morocco to UTC+0 from 2026-09-20. If layers carry different versions,
the same local time converts to UTC an hour apart in Spark and in pandas or pendulum.
