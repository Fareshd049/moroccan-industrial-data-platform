# Data dictionary

Generated on 2026-12-06 from the **live warehouse catalogue** (`information_schema` + `pg_description`) after the
pipeline run `manual_clean_2`, and completed by hand with grains and a glossary. Row counts come from that run.
To regenerate the catalogue part: [`scripts/gen_data_dictionary.py`](../scripts/gen_data_dictionary.py) (read-only queries).

## Conventions

| Convention | Meaning |
|---|---|
| `*_key` | surrogate key = `abs(xxhash64(natural key))`, deterministic across full rebuilds |
| `-1` | **Unknown** member present in every dimension (facts never lose rows to a missing reference) |
| `*_id` | natural / business key from the source system (`V00042`, `D00017`, `LOC003`, `DEP02`, `FT00000001`) |
| `*_utc` / `*_local` | UTC timestamp / Africa/Casablanca wall-clock time (IANA 2026f rules) |
| `date_key` | `yyyymmdd` integer, FK to `dim_date` |
| `*_mad` | Moroccan dirham, VAT included as charged |
| `year_month` | `YYYY-MM` text |

## Layers and schemas

| Layer | Location | Content |
|---|---|---|
| Bronze | `data/bronze/<source_system>/<dataset>/ingestion_date=*/` (Parquet) | raw values as text + lineage: `_batch_id`, `_ingested_at`, `_source_system`, `_source_name` (file path), `_source_format`, `_record_hash` (SHA-256), `_is_duplicate_in_batch` |
| Silver | `data/silver/<dataset>` (Delta) | typed, standardised, UTC, PII-minimised valid rows |
| Silver quarantine | `data/silver/quarantine/<dataset>` (Delta) | rejected rows: `_reject_reason`, natural key, raw columns, lineage |
| Gold | `data/gold/<table>` (Delta) | star schema + KPIs (same tables as `warehouse`) |
| `warehouse` | PostgreSQL | star schema loaded from Gold |
| `marts`, `bi` | PostgreSQL (dbt) | business marts; Power BI views with friendly captions |
| `audit` | PostgreSQL | `pipeline_runs`, `data_quality_results` |

## Grain of each warehouse table

| Table | One row per | Rows |
|---|---|---|
| `dim_date` | calendar day 2025-12-01 → 2026-11-30 (holidays, Ramadan, working day) | 366* |
| `dim_department` | department (6) | 7 |
| `dim_location` | site / station / port / mine (56) | 57 |
| `dim_vehicle` | vehicle (560) | 561 |
| `dim_driver` | driver (724), PII-minimised | 725 |
| `fact_fuel_transactions` | valid fuel-card transaction | 104,353 |
| `fact_vehicle_operations` | operation (trip / shift) from the TMS | 140,297 |
| `fact_maintenance` | valid work order | 3,107 |
| `fuel_anomalies` | transaction × anomaly type | 1,392 |
| `agg_vehicle_daily_telemetry` | vehicle × UTC day with telemetry | 138,307 |
| `agg_kpi_vehicle_monthly` | vehicle × month | 6,533 |

\* 365 days + the Unknown member.

## Glossary of non-obvious columns

| Column | Table(s) | Definition |
|---|---|---|
| `distance_since_prev_km` | fact_fuel_transactions | odometer now − odometer at the vehicle's previous fill (fill-to-fill) |
| `consumption_l_per_100km` | fact_fuel_transactions | `quantity_l / distance_since_prev_km × 100`, road vehicles |
| `consumption_l_per_hour` | fact_fuel_transactions | `quantity_l / hours_since_prev`, equipment (engine-hour based) |
| `is_assigned_driver` | fact_fuel_transactions | the driver is the vehicle's assigned driver on that date |
| `is_anomaly`, `anomaly_types` | fact_fuel_transactions | at least one high/medium anomaly; comma-separated sorted types |
| `anomaly_type`, `metric_value`, `threshold` | fuel_anomalies | rule name, measured value, limit (see [pipeline design §4](pipeline_design.md)) |
| `severity` | fuel_anomalies | `high` (odometer regression, impossible consumption), `medium` (sustained over-consumption), `low` (unassigned driver, night refuel) |
| `days_in_service` | agg_kpi_vehicle_monthly | days of the month between acquisition and retirement |
| `operating_days` | agg_kpi_vehicle_monthly | days with ≥ 1 completed operation |
| `downtime_days` | agg_kpi_vehicle_monthly | days overlapping a workshop work order |
| `utilization_rate` | agg_kpi_vehicle_monthly | operating days / (days in service − downtime days) |
| `availability_rate` | agg_kpi_vehicle_monthly | (days in service − downtime days) / days in service |
| `tonne_km` | agg_kpi_vehicle_monthly, ops | `load_tonnes × distance_km` |
| `fuel_l_per_100km`, `fuel_l_per_hour` | KPIs, marts | **weighted**: Σ litres / Σ km × 100 (never an average of per-fill ratios) |
| `nominal_consumption` | dim_vehicle, KPIs | manufacturer consumption (L/100 km or L/h, see `consumption_unit`) |
| `downtime_hours`, `mttr_hours` | fact_maintenance, marts | closed − opened; MTTR = breakdown downtime / breakdowns |
| `cin_hash` | dim_driver | salted SHA-256 of the national ID card number (salt in `PII_HASH_SALT`) |
| `phone_masked`, `birth_year` | dim_driver | `+2126****1234`; year only |

## Silver reject reasons (quarantine)

| Dataset | Reasons (in evaluation order; the first failing rule is recorded) |
|---|---|
| fuel_transactions | missing_transaction_id, duplicate_transaction_id, invalid_timestamp, missing_vehicle_id, unknown_vehicle_id, unknown_driver_id, unknown_station_id, non_positive_quantity, quantity_exceeds_tank, invalid_fuel_type, amount_mismatch |
| maintenance_work_orders | malformed_record, duplicate_work_order_id, invalid_timestamp, unknown_vehicle_id, unknown_workshop_location_id, closed_before_opened, negative_labor_hours, total_cost_mismatch |
| telemetry_pings | malformed_json, missing_vehicle_id, unknown_vehicle_id, invalid_timestamp, future_timestamp, invalid_gps, duplicate_ping, invalid_speed, invalid_fuel_level |
| operations | malformed_record, invalid_timestamp, unknown_vehicle_id, unknown_driver_id, unknown_location_id, negative_distance, end_before_start, invalid_status |
| driver_assignments | malformed_record, unknown_vehicle_id, unknown_driver_id, end_before_start |
| master data | missing_*_id, duplicate_*_id, unknown_department_id, unknown_home_location_id, invalid_coordinates, invalid_tank_capacity, invalid_nominal_consumption |

## Catalogue (generated)

#### `audit.data_quality_results` (table)

| Column | Type | Null | Key | Description |
|---|---|---|---|---|
| `run_id` | character varying | no | PK |  |
| `check_name` | character varying | no | PK |  |
| `layer` | character varying | no |  |  |
| `dataset` | character varying | no |  |  |
| `severity` | character varying | no |  |  |
| `status` | character varying | no |  |  |
| `observed` | double precision | yes |  |  |
| `threshold` | double precision | yes |  |  |
| `details` | text | yes |  |  |
| `checked_at` | timestamp with time zone | no |  |  |

#### `audit.pipeline_runs` (table)

| Column | Type | Null | Key | Description |
|---|---|---|---|---|
| `run_id` | character varying | no | PK |  |
| `pipeline` | character varying | no |  |  |
| `step` | character varying | no |  |  |
| `status` | character varying | no |  |  |
| `started_at` | timestamp with time zone | no |  |  |
| `finished_at` | timestamp with time zone | yes |  |  |
| `rows_written` | bigint | yes |  |  |
| `details` | jsonb | yes |  |  |

#### `bi.v_dim_date` (view)

| Column | Type | Null | Key | Description |
|---|---|---|---|---|
| `date_key` | integer | yes |  |  |
| `Date` | date | yes |  |  |
| `Year` | smallint | yes |  |  |
| `Quarter` | smallint | yes |  |  |
| `Month Number` | smallint | yes |  |  |
| `Month` | character varying | yes |  |  |
| `Year Month` | character | yes |  |  |
| `ISO Week` | smallint | yes |  |  |
| `Weekday` | character varying | yes |  |  |
| `Is Weekend` | boolean | yes |  |  |
| `Is Public Holiday` | boolean | yes |  |  |
| `Is Ramadan` | boolean | yes |  |  |
| `Is Working Day` | boolean | yes |  |  |

#### `bi.v_dim_department` (view)

| Column | Type | Null | Key | Description |
|---|---|---|---|---|
| `department_key` | bigint | yes |  |  |
| `Department ID` | character varying | yes |  |  |
| `Department` | character varying | yes |  |  |
| `Cost Center` | character varying | yes |  |  |

#### `bi.v_dim_driver` (view)

| Column | Type | Null | Key | Description |
|---|---|---|---|---|
| `driver_key` | bigint | yes |  |  |
| `Driver ID` | character varying | yes |  |  |
| `Driver` | character varying | yes |  |  |
| `License Class` | character varying | yes |  |  |
| `Tenure (years)` | numeric | yes |  |  |
| `Employment Status` | character varying | yes |  |  |

#### `bi.v_dim_location` (view)

| Column | Type | Null | Key | Description |
|---|---|---|---|---|
| `location_key` | bigint | yes |  |  |
| `Location ID` | character varying | yes |  |  |
| `Location` | character varying | yes |  |  |
| `Location Type` | character varying | yes |  |  |
| `City` | character varying | yes |  |  |
| `Region` | character varying | yes |  |  |
| `Latitude` | numeric | yes |  |  |
| `Longitude` | numeric | yes |  |  |

#### `bi.v_dim_vehicle` (view)

| Column | Type | Null | Key | Description |
|---|---|---|---|---|
| `vehicle_key` | bigint | yes |  |  |
| `Vehicle ID` | character varying | yes |  |  |
| `Plate` | character varying | yes |  |  |
| `Vehicle Type` | character varying | yes |  |  |
| `Category` | character varying | yes |  |  |
| `Make` | character varying | yes |  |  |
| `Model` | character varying | yes |  |  |
| `Model Year` | smallint | yes |  |  |
| `Age (years)` | smallint | yes |  |  |
| `Fuel Type` | character varying | yes |  |  |
| `Tank (L)` | integer | yes |  |  |
| `Nominal Consumption` | numeric | yes |  |  |
| `Consumption Unit` | character varying | yes |  |  |
| `Department` | character varying | yes |  |  |
| `Status` | character varying | yes |  |  |

#### `bi.v_fact_fuel_transactions` (view)

| Column | Type | Null | Key | Description |
|---|---|---|---|---|
| `transaction_id` | character varying | yes |  |  |
| `date_key` | integer | yes |  |  |
| `vehicle_key` | bigint | yes |  |  |
| `driver_key` | bigint | yes |  |  |
| `station_location_key` | bigint | yes |  |  |
| `department_key` | bigint | yes |  |  |
| `Fuel Type` | character varying | yes |  |  |
| `Litres` | numeric | yes |  |  |
| `Unit Price (MAD)` | numeric | yes |  |  |
| `Amount (MAD)` | numeric | yes |  |  |
| `Km Since Previous Fill` | numeric | yes |  |  |
| `L/100km` | numeric | yes |  |  |
| `L/h` | numeric | yes |  |  |
| `Is Anomaly` | boolean | yes |  |  |
| `Anomaly Types` | character varying | yes |  |  |
| `Assigned Driver` | boolean | yes |  |  |

#### `bi.v_fact_maintenance` (view)

| Column | Type | Null | Key | Description |
|---|---|---|---|---|
| `work_order_id` | character varying | yes |  |  |
| `date_key` | integer | yes |  |  |
| `vehicle_key` | bigint | yes |  |  |
| `workshop_location_key` | bigint | yes |  |  |
| `department_key` | bigint | yes |  |  |
| `Maintenance Type` | character varying | yes |  |  |
| `Category` | character varying | yes |  |  |
| `Priority` | character varying | yes |  |  |
| `Status` | character varying | yes |  |  |
| `External Garage` | boolean | yes |  |  |
| `Downtime (h)` | numeric | yes |  |  |
| `Labor Cost (MAD)` | numeric | yes |  |  |
| `Parts Cost (MAD)` | numeric | yes |  |  |
| `Total Cost (MAD)` | numeric | yes |  |  |

#### `bi.v_fact_vehicle_operations` (view)

| Column | Type | Null | Key | Description |
|---|---|---|---|---|
| `operation_id` | bigint | yes |  |  |
| `date_key` | integer | yes |  |  |
| `vehicle_key` | bigint | yes |  |  |
| `driver_key` | bigint | yes |  |  |
| `department_key` | bigint | yes |  |  |
| `origin_location_key` | bigint | yes |  |  |
| `destination_location_key` | bigint | yes |  |  |
| `Operation Type` | character varying | yes |  |  |
| `Cargo` | character varying | yes |  |  |
| `Status` | character varying | yes |  |  |
| `Trips` | integer | yes |  |  |
| `Distance (km)` | numeric | yes |  |  |
| `Engine Hours` | numeric | yes |  |  |
| `Load (t)` | numeric | yes |  |  |
| `Tonne-km` | numeric | yes |  |  |
| `Duration (h)` | numeric | yes |  |  |

#### `bi.v_fuel_anomalies` (view)

| Column | Type | Null | Key | Description |
|---|---|---|---|---|
| `transaction_id` | character varying | yes |  |  |
| `Anomaly Type` | character varying | yes |  |  |
| `Severity` | character varying | yes |  |  |
| `Date` | date | yes |  |  |
| `Year Month` | text | yes |  |  |
| `Vehicle ID` | character varying | yes |  |  |
| `Plate` | character varying | yes |  |  |
| `Vehicle Type` | character varying | yes |  |  |
| `Department` | character varying | yes |  |  |
| `Metric` | double precision | yes |  |  |
| `Threshold` | double precision | yes |  |  |
| `Litres` | numeric | yes |  |  |
| `Amount (MAD)` | numeric | yes |  |  |

#### `bi.v_kpi_vehicle_monthly` (view)

| Column | Type | Null | Key | Description |
|---|---|---|---|---|
| `vehicle_key` | bigint | yes |  |  |
| `date_key` | integer | yes |  |  |
| `Year Month` | character | yes |  |  |
| `Days In Service` | integer | yes |  |  |
| `Operating Days` | integer | yes |  |  |
| `Downtime Days` | integer | yes |  |  |
| `Utilization Rate` | numeric | yes |  |  |
| `Availability Rate` | numeric | yes |  |  |
| `Distance (km)` | numeric | yes |  |  |
| `Engine Hours` | numeric | yes |  |  |
| `Fuel (L)` | numeric | yes |  |  |
| `Fuel Cost (MAD)` | numeric | yes |  |  |
| `L/100km` | numeric | yes |  |  |
| `L/h` | numeric | yes |  |  |
| `Maintenance Cost (MAD)` | numeric | yes |  |  |
| `Breakdowns` | integer | yes |  |  |
| `Anomalous Transactions` | integer | yes |  |  |

#### `marts.mart_fleet_monthly_performance` (table, 6,533 rows)

| Column | Type | Null | Key | Description |
|---|---|---|---|---|
| `vehicle_id` | character varying | yes |  |  |
| `year_month` | character | yes |  |  |
| `month_start` | date | yes |  |  |
| `vehicle_type` | character varying | yes |  |  |
| `vehicle_category` | character varying | yes |  |  |
| `make` | character varying | yes |  |  |
| `model_year` | smallint | yes |  |  |
| `vehicle_age_years` | smallint | yes |  |  |
| `department_id` | character varying | yes |  |  |
| `department_name` | character varying | yes |  |  |
| `days_in_service` | integer | yes |  |  |
| `operating_days` | integer | yes |  |  |
| `downtime_days` | integer | yes |  |  |
| `utilization_rate` | numeric | yes |  |  |
| `availability_rate` | numeric | yes |  |  |
| `operations` | integer | yes |  |  |
| `distance_km` | numeric | yes |  |  |
| `engine_hours` | numeric | yes |  |  |
| `tonne_km` | numeric | yes |  |  |
| `fuel_l` | numeric | yes |  |  |
| `fuel_cost_mad` | numeric | yes |  |  |
| `fuel_transactions` | integer | yes |  |  |
| `fuel_l_per_100km` | numeric | yes |  |  |
| `fuel_l_per_hour` | numeric | yes |  |  |
| `nominal_consumption` | numeric | yes |  |  |
| `consumption_vs_nominal` | numeric | yes |  |  |
| `work_orders` | integer | yes |  |  |
| `breakdowns` | integer | yes |  |  |
| `maintenance_cost_mad` | numeric | yes |  |  |
| `downtime_hours` | numeric | yes |  |  |
| `anomalous_transactions` | integer | yes |  |  |
| `operating_cost_mad` | numeric | yes |  |  |
| `fuel_cost_per_km_mad` | numeric | yes |  |  |
| `operating_cost_per_km_mad` | numeric | yes |  |  |
| `dbt_loaded_at` | timestamp with time zone | yes |  |  |

#### `marts.mart_fleet_summary` (table, 7 rows)

| Column | Type | Null | Key | Description |
|---|---|---|---|---|
| `department_id` | character varying | yes |  |  |
| `department_name` | character varying | yes |  |  |
| `vehicles` | bigint | yes |  |  |
| `distance_km` | numeric | yes |  |  |
| `fuel_l` | numeric | yes |  |  |
| `fuel_cost_mad` | numeric | yes |  |  |
| `maintenance_cost_mad` | numeric | yes |  |  |
| `road_fuel_l_per_100km` | numeric | yes |  |  |
| `utilization_rate` | numeric | yes |  |  |
| `availability_rate` | numeric | yes |  |  |
| `downtime_days` | bigint | yes |  |  |
| `breakdowns` | bigint | yes |  |  |
| `anomalous_transactions` | bigint | yes |  |  |
| `period_start` | date | yes |  |  |
| `period_end` | date | yes |  |  |

#### `marts.mart_fuel_anomalies` (table, 1,392 rows)

| Column | Type | Null | Key | Description |
|---|---|---|---|---|
| `transaction_id` | character varying | yes |  |  |
| `anomaly_type` | character varying | yes |  |  |
| `severity` | character varying | yes |  |  |
| `transaction_date` | date | yes |  |  |
| `year_month` | text | yes |  |  |
| `vehicle_id` | character varying | yes |  |  |
| `vehicle_type` | character varying | yes |  |  |
| `plate_number` | character varying | yes |  |  |
| `department_name` | character varying | yes |  |  |
| `driver_id` | character varying | yes |  |  |
| `metric_value` | double precision | yes |  |  |
| `threshold` | double precision | yes |  |  |
| `quantity_l` | numeric | yes |  |  |
| `amount_mad` | numeric | yes |  |  |
| `dbt_loaded_at` | timestamp with time zone | yes |  |  |

#### `marts.mart_fuel_efficiency` (table, 264 rows)

| Column | Type | Null | Key | Description |
|---|---|---|---|---|
| `year_month` | character | yes |  |  |
| `department_id` | character varying | yes |  |  |
| `department_name` | character varying | yes |  |  |
| `vehicle_type` | character varying | yes |  |  |
| `vehicle_category` | character varying | yes |  |  |
| `vehicles` | bigint | yes |  |  |
| `distance_km` | numeric | yes |  |  |
| `engine_hours` | numeric | yes |  |  |
| `fuel_l` | numeric | yes |  |  |
| `fuel_cost_mad` | numeric | yes |  |  |
| `fuel_l_per_100km` | numeric | yes |  |  |
| `fuel_l_per_hour` | numeric | yes |  |  |
| `weighted_nominal_consumption` | numeric | yes |  |  |
| `consumption_vs_nominal` | numeric | yes |  |  |

#### `marts.mart_fuel_expenditure_monthly` (table, 72 rows)

| Column | Type | Null | Key | Description |
|---|---|---|---|---|
| `year_month` | character | yes |  |  |
| `department_id` | character varying | yes |  |  |
| `department_name` | character varying | yes |  |  |
| `fuel_transactions` | bigint | yes |  |  |
| `fuel_l` | numeric | yes |  |  |
| `fuel_cost_mad` | numeric | yes |  |  |
| `avg_price_mad_per_l` | numeric | yes |  |  |
| `anomalous_spend_mad` | numeric | yes |  |  |
| `prev_month_cost_mad` | numeric | yes |  |  |
| `mom_change_pct` | numeric | yes |  |  |

#### `marts.mart_maintenance_summary` (table, 675 rows)

| Column | Type | Null | Key | Description |
|---|---|---|---|---|
| `year_month` | character | yes |  |  |
| `department_id` | character varying | yes |  |  |
| `department_name` | character varying | yes |  |  |
| `vehicle_type` | character varying | yes |  |  |
| `maintenance_type` | character varying | yes |  |  |
| `work_orders` | bigint | yes |  |  |
| `open_work_orders` | bigint | yes |  |  |
| `external_repairs` | bigint | yes |  |  |
| `total_cost_mad` | numeric | yes |  |  |
| `parts_cost_mad` | numeric | yes |  |  |
| `labor_cost_mad` | numeric | yes |  |  |
| `avg_cost_per_work_order_mad` | numeric | yes |  |  |
| `downtime_hours` | numeric | yes |  |  |
| `mttr_hours` | numeric | yes |  |  |

#### `marts.mart_vehicle_downtime` (table, 560 rows)

| Column | Type | Null | Key | Description |
|---|---|---|---|---|
| `vehicle_id` | character varying | yes |  |  |
| `vehicle_type` | character varying | yes |  |  |
| `vehicle_category` | character varying | yes |  |  |
| `department_name` | character varying | yes |  |  |
| `days_in_service` | bigint | yes |  |  |
| `downtime_days` | bigint | yes |  |  |
| `operating_days` | bigint | yes |  |  |
| `downtime_hours` | numeric | yes |  |  |
| `breakdowns` | bigint | yes |  |  |
| `work_orders` | bigint | yes |  |  |
| `maintenance_cost_mad` | numeric | yes |  |  |
| `availability_rate` | numeric | yes |  |  |
| `utilization_rate` | numeric | yes |  |  |
| `mtbf_operating_days` | numeric | yes |  |  |
| `downtime_rank` | bigint | yes |  |  |

#### `marts.mart_vehicle_scorecard` (table, 560 rows)

| Column | Type | Null | Key | Description |
|---|---|---|---|---|
| `vehicle_id` | character varying | yes |  |  |
| `vehicle_type` | character varying | yes |  |  |
| `vehicle_category` | character varying | yes |  |  |
| `department_name` | character varying | yes |  |  |
| `vehicle_age_years` | smallint | yes |  |  |
| `distance_km` | numeric | yes |  |  |
| `engine_hours` | numeric | yes |  |  |
| `fuel_l` | numeric | yes |  |  |
| `fuel_cost_mad` | numeric | yes |  |  |
| `maintenance_cost_mad` | numeric | yes |  |  |
| `operating_cost_mad` | numeric | yes |  |  |
| `anomalous_transactions` | bigint | yes |  |  |
| `breakdowns` | bigint | yes |  |  |
| `utilization_rate` | numeric | yes |  |  |
| `nominal_consumption` | numeric | yes |  |  |
| `actual_consumption` | numeric | yes |  |  |
| `consumption_vs_nominal` | numeric | yes |  |  |
| `operating_cost_per_unit_mad` | numeric | yes |  |  |
| `cost_efficiency_rank_in_type` | bigint | yes |  |  |

#### `warehouse.agg_kpi_vehicle_monthly` (table, 6,533 rows)

| Column | Type | Null | Key | Description |
|---|---|---|---|---|
| `vehicle_id` | character varying | no | PK |  |
| `vehicle_key` | bigint | no | FK |  |
| `year_month` | character | no | PK |  |
| `days_in_service` | integer | yes |  |  |
| `operating_days` | integer | yes |  |  |
| `downtime_days` | integer | yes |  |  |
| `utilization_rate` | numeric | yes |  |  |
| `availability_rate` | numeric | yes |  |  |
| `operations` | integer | yes |  |  |
| `distance_km` | numeric | yes |  |  |
| `engine_hours` | numeric | yes |  |  |
| `tonne_km` | numeric | yes |  |  |
| `fuel_l` | numeric | yes |  |  |
| `fuel_cost_mad` | numeric | yes |  |  |
| `fuel_transactions` | integer | yes |  |  |
| `fuel_l_per_100km` | numeric | yes |  |  |
| `fuel_l_per_hour` | numeric | yes |  |  |
| `nominal_consumption` | numeric | yes |  |  |
| `work_orders` | integer | yes |  |  |
| `breakdowns` | integer | yes |  |  |
| `maintenance_cost_mad` | numeric | yes |  |  |
| `downtime_hours` | numeric | yes |  |  |
| `anomalous_transactions` | integer | yes |  |  |

#### `warehouse.agg_vehicle_daily_telemetry` (table, 138,307 rows)

| Column | Type | Null | Key | Description |
|---|---|---|---|---|
| `vehicle_id` | character varying | no | PK |  |
| `event_date` | date | no | PK |  |
| `pings` | integer | yes |  |  |
| `first_ping_utc` | timestamp with time zone | yes |  |  |
| `last_ping_utc` | timestamp with time zone | yes |  |  |
| `active_hours` | numeric | yes |  |  |
| `telemetry_km` | numeric | yes |  |  |
| `avg_moving_speed_kmh` | numeric | yes |  |  |
| `max_speed_kmh` | numeric | yes |  |  |
| `speeding_pings` | integer | yes |  |  |
| `max_engine_temp_c` | numeric | yes |  |  |
| `overheat_pings` | integer | yes |  |  |
| `min_fuel_level_pct` | numeric | yes |  |  |

#### `warehouse.dim_date` (table, 366 rows)

| Column | Type | Null | Key | Description |
|---|---|---|---|---|
| `date_key` | integer | no | PK |  |
| `full_date` | date | no | UQ |  |
| `year` | smallint | no |  |  |
| `quarter` | smallint | no |  |  |
| `month` | smallint | no |  |  |
| `month_name` | character varying | no |  |  |
| `year_month` | character | no |  |  |
| `iso_week` | smallint | no |  |  |
| `day_of_month` | smallint | no |  |  |
| `day_of_week` | smallint | no |  |  |
| `day_name` | character varying | no |  |  |
| `is_weekend` | boolean | no |  |  |
| `is_public_holiday` | boolean | no |  |  |
| `is_ramadan` | boolean | no |  |  |

#### `warehouse.dim_department` (table, 7 rows)

| Column | Type | Null | Key | Description |
|---|---|---|---|---|
| `department_key` | bigint | no | PK |  |
| `department_id` | character varying | no | UQ |  |
| `department_name` | character varying | no |  |  |
| `cost_center` | character varying | yes |  |  |
| `primary_site_id` | character varying | yes |  |  |

#### `warehouse.dim_driver` (table, 725 rows)

| Column | Type | Null | Key | Description |
|---|---|---|---|---|
| `driver_key` | bigint | no | PK |  |
| `driver_id` | character varying | no | UQ |  |
| `full_name` | character varying | no |  |  |
| `license_class` | character varying | yes |  |  |
| `license_expiry_date` | date | yes |  |  |
| `birth_year` | smallint | yes |  |  |
| `hire_date` | date | yes |  |  |
| `tenure_years` | numeric | yes |  |  |
| `department_id` | character varying | yes |  |  |
| `department_key` | bigint | no | FK |  |
| `home_location_id` | character varying | yes |  |  |
| `employment_status` | character varying | yes |  |  |

#### `warehouse.dim_location` (table, 57 rows)

| Column | Type | Null | Key | Description |
|---|---|---|---|---|
| `location_key` | bigint | no | PK |  |
| `location_id` | character varying | no | UQ |  |
| `location_name` | character varying | no |  |  |
| `location_type` | character varying | yes |  |  |
| `city` | character varying | yes |  |  |
| `region` | character varying | yes |  |  |
| `latitude` | numeric | yes |  |  |
| `longitude` | numeric | yes |  |  |
| `parent_location_id` | character varying | yes |  |  |

#### `warehouse.dim_vehicle` (table, 561 rows)

| Column | Type | Null | Key | Description |
|---|---|---|---|---|
| `vehicle_key` | bigint | no | PK |  |
| `vehicle_id` | character varying | no | UQ |  |
| `plate_number` | character varying | yes |  |  |
| `vin` | character varying | yes |  |  |
| `vehicle_type` | character varying | no |  |  |
| `vehicle_category` | character varying | yes |  |  |
| `make` | character varying | yes |  |  |
| `model` | character varying | yes |  |  |
| `model_year` | smallint | yes |  |  |
| `fuel_type` | character varying | yes |  |  |
| `tank_capacity_l` | integer | yes |  |  |
| `nominal_consumption` | numeric | yes |  |  |
| `consumption_unit` | character varying | yes |  |  |
| `max_payload_t` | numeric | yes |  |  |
| `service_interval` | integer | yes |  |  |
| `department_id` | character varying | yes |  |  |
| `department_key` | bigint | no | FK |  |
| `home_location_id` | character varying | yes |  |  |
| `home_location_key` | bigint | no | FK |  |
| `acquisition_date` | date | yes |  |  |
| `acquisition_cost_mad` | numeric | yes |  |  |
| `status` | character varying | yes |  |  |
| `retirement_date` | date | yes |  |  |
| `vehicle_age_years` | smallint | yes |  |  |

#### `warehouse.fact_fuel_transactions` (table, 104,353 rows)

Grain: one fuel purchase (fuel card / internal depot). Consumption is computed fill-to-fill.

| Column | Type | Null | Key | Description |
|---|---|---|---|---|
| `transaction_id` | character varying | no | PK |  |
| `date_key` | integer | no | FK |  |
| `vehicle_key` | bigint | no | FK |  |
| `driver_key` | bigint | no | FK |  |
| `station_location_key` | bigint | no | FK |  |
| `department_key` | bigint | no | FK |  |
| `transaction_ts_utc` | timestamp with time zone | no |  |  |
| `transaction_ts_local` | timestamp without time zone | no |  |  |
| `fuel_type` | character varying | no |  |  |
| `quantity_l` | numeric | no |  |  |
| `unit_price_mad` | numeric | no |  |  |
| `amount_mad` | numeric | no |  |  |
| `odometer_km` | numeric | yes |  |  |
| `engine_hours` | numeric | yes |  |  |
| `distance_since_prev_km` | numeric | yes |  |  |
| `hours_since_prev` | numeric | yes |  |  |
| `consumption_l_per_100km` | numeric | yes |  |  |
| `consumption_l_per_hour` | numeric | yes |  |  |
| `payment_method` | character varying | yes |  |  |
| `is_assigned_driver` | boolean | yes |  |  |
| `is_anomaly` | boolean | no |  |  |
| `anomaly_types` | character varying | yes |  |  |

#### `warehouse.fact_maintenance` (table, 3,107 rows)

Grain: one CMMS work order (preventive, corrective or breakdown).

| Column | Type | Null | Key | Description |
|---|---|---|---|---|
| `work_order_id` | character varying | no | PK |  |
| `opened_date_key` | integer | no | FK |  |
| `closed_date_key` | integer | yes | FK |  |
| `vehicle_key` | bigint | no | FK |  |
| `workshop_location_key` | bigint | no | FK |  |
| `department_key` | bigint | no | FK |  |
| `maintenance_type` | character varying | no |  |  |
| `category` | character varying | yes |  |  |
| `priority` | character varying | yes |  |  |
| `status` | character varying | yes |  |  |
| `external_garage` | boolean | yes |  |  |
| `downtime_hours` | numeric | yes |  |  |
| `labor_hours` | numeric | yes |  |  |
| `labor_cost_mad` | numeric | yes |  |  |
| `parts_cost_mad` | numeric | yes |  |  |
| `total_cost_mad` | numeric | yes |  |  |
| `parts_lines` | integer | yes |  |  |
| `opened_at_utc` | timestamp with time zone | yes |  |  |
| `closed_at_utc` | timestamp with time zone | yes |  |  |

#### `warehouse.fact_vehicle_operations` (table, 140,297 rows)

Grain: one dispatched operation (road trip or equipment shift) from the TMS.

| Column | Type | Null | Key | Description |
|---|---|---|---|---|
| `operation_id` | bigint | no | PK |  |
| `date_key` | integer | no | FK |  |
| `vehicle_key` | bigint | no | FK |  |
| `driver_key` | bigint | no | FK |  |
| `department_key` | bigint | no | FK |  |
| `origin_location_key` | bigint | no | FK |  |
| `destination_location_key` | bigint | no | FK |  |
| `operation_type` | character varying | no |  |  |
| `cargo_type` | character varying | yes |  |  |
| `status` | character varying | no |  |  |
| `trip_count` | integer | yes |  |  |
| `distance_km` | numeric | yes |  |  |
| `engine_hours` | numeric | yes |  |  |
| `load_tonnes` | numeric | yes |  |  |
| `tonne_km` | numeric | yes |  |  |
| `duration_hours` | numeric | yes |  |  |
| `start_ts_utc` | timestamp with time zone | yes |  |  |
| `end_ts_utc` | timestamp with time zone | yes |  |  |

#### `warehouse.fuel_anomalies` (table, 1,392 rows)

| Column | Type | Null | Key | Description |
|---|---|---|---|---|
| `transaction_id` | character varying | no | FK,PK |  |
| `anomaly_type` | character varying | no | PK |  |
| `severity` | character varying | no |  |  |
| `vehicle_id` | character varying | no |  |  |
| `driver_id` | character varying | yes |  |  |
| `transaction_date` | date | no |  |  |
| `transaction_ts_utc` | timestamp with time zone | yes |  |  |
| `metric_value` | double precision | yes |  |  |
| `threshold` | double precision | yes |  |  |
| `quantity_l` | numeric | yes |  |  |
| `amount_mad` | numeric | yes |  |  |
