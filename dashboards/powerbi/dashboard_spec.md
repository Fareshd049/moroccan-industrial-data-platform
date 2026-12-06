# Power BI — connection guide and dashboard specification

No `.pbix` file is committed: a binary report can't be reviewed or diffed, and building it is a manual step.
This spec is the contract for whoever builds the report. Everything it relies on already exists and is tested
in the `bi` schema (dbt models `dbt/models/bi/`).

## 1. Connect

| Setting | Value |
|---|---|
| Connector | PostgreSQL database (Npgsql is bundled with Power BI Desktop) |
| Server | `localhost:5433` |
| Database | `industrial_ops` |
| Mode | **Import** (refresh after the 02:00 pipeline); DirectQuery works but every visual becomes a query |
| Credentials | Database authentication, user **`miop_reader`** (read-only; password from `.env`, never saved in the report) |
| Tables | only the `bi` schema: `v_dim_*`, `v_fact_*`, `v_kpi_vehicle_monthly`, `v_fuel_anomalies` |

`miop_reader` has `SELECT` on `bi`, `marts`, `warehouse` and `audit` only: the report can't modify anything.

## 2. Model (star schema)

```
                v_dim_date (date_key)
                     │ 1
   v_dim_vehicle ─1──┼──*─ v_fact_fuel_transactions ─*──1─ v_dim_driver
        │ 1          │                │*
        │            ├──*─ v_fact_vehicle_operations     1│ v_dim_location (station_location_key)
        │            ├──*─ v_fact_maintenance
        │            └──*─ v_kpi_vehicle_monthly
        └──────────────*─ v_fuel_anomalies (transaction_id → fact, single direction)
   v_dim_department ─1──* every fact (department_key)
```

* All relationships are **single-direction**, dimension → fact, on the `*_key` columns.
* Mark `v_dim_date` as the date table (column `Date`).
* `-1` keys are the "Unknown" member: keep them, as they make data issues visible instead of losing rows.
* Hide every `*_key` column in report view.

## 3. Measures (DAX)

```DAX
Fuel Litres          = SUM ( v_fact_fuel_transactions[Litres] )
Fuel Spend (MAD)     = SUM ( v_fact_fuel_transactions[Amount (MAD)] )
Avg Price (MAD/L)    = DIVIDE ( [Fuel Spend (MAD)], [Fuel Litres] )
Distance (km)        = SUM ( v_fact_vehicle_operations[Distance (km)] )
Engine Hours         = SUM ( v_fact_vehicle_operations[Engine Hours] )
-- weighted, road vehicles only: never average per-row L/100km
L per 100 km         = DIVIDE ( CALCULATE ( [Fuel Litres], v_dim_vehicle[Category] = "road" ),
                                CALCULATE ( [Distance (km)], v_dim_vehicle[Category] = "road" ) ) * 100
L per Hour           = DIVIDE ( CALCULATE ( [Fuel Litres], v_dim_vehicle[Category] = "equipment" ),
                                CALCULATE ( [Engine Hours], v_dim_vehicle[Category] = "equipment" ) )
Maintenance Cost     = SUM ( v_fact_maintenance[Total Cost (MAD)] )
Downtime Hours       = SUM ( v_fact_maintenance[Downtime (h)] )
Breakdowns           = CALCULATE ( COUNTROWS ( v_fact_maintenance ), v_fact_maintenance[Maintenance Type] = "breakdown" )
MTTR (h)             = DIVIDE ( CALCULATE ( [Downtime Hours], v_fact_maintenance[Maintenance Type] = "breakdown" ), [Breakdowns] )
Utilisation          = AVERAGE ( v_kpi_vehicle_monthly[Utilization Rate] )
Anomalous Fills      = DISTINCTCOUNT ( v_fuel_anomalies[transaction_id] )  -- key column kept technical
Anomaly Rate         = DIVIDE ( [Anomalous Fills], COUNTROWS ( v_fact_fuel_transactions ) )
Cost per km (MAD)    = DIVIDE ( [Fuel Spend (MAD)] + [Maintenance Cost], [Distance (km)] )
```

Exact column captions are in `dbt/models/bi/*.sql`. If a caption above differs, the view is authoritative.

## 4. Pages

| # | Page | Audience | Visuals |
|---|---|---|---|
| 1 | **Executive overview** | Operations director | KPI cards: Fuel Spend, L/100 km, L/h, Utilisation, Maintenance Cost, Anomalous Fills · line: monthly spend vs litres · bar: spend by department · map: stations by litres |
| 2 | **Fuel efficiency** | Fleet manager | matrix department × vehicle type (L/100 km, L/h, vs nominal) · scatter: vehicles (distance vs L/100 km) · trend by month · top 15 worst vehicles |
| 3 | **Fuel anomalies / fraud** | Internal audit | table of anomalies (severity, type, vehicle, driver, station, litres, metric vs threshold) · bar by anomaly type · heat map hour × weekday (night refuels) · drill-through to vehicle |
| 4 | **Maintenance & availability** | Maintenance manager | cost by type (preventive / corrective / breakdown) · MTTR trend · downtime by department · top vehicles by cost per km |
| 5 | **Vehicle drill-through** | All | vehicle card + monthly KPIs + fill history (L/100 km over time with the 1.25× threshold line) |
| 6 | **Data quality** | Data team | from `audit.data_quality_results` (via `marts`/`audit`): status per run, quarantine rate per table, failed checks |

Slicers on every page: date (month), department, vehicle type, category (road / equipment).

## 5. Refresh

* Import mode: schedule the refresh after the pipeline (pipeline 02:00 → refresh 04:00). For a local demo,
  refresh manually.
* In production (Azure), use the on-premises data gateway or Private Endpoint to Azure PostgreSQL, a service
  principal, and incremental refresh on `date_key` (see the Azure architecture).

## 6. Acceptance checks for the built report

* Fuel Spend on page 1 for a month equals `select sum(amount_mad) from marts.mart_fuel_expenditure_monthly where year_month = ...`
  (the same reconciliation dbt tests).
* The 6 fraud vehicles of the generated data (`V00176, V00180, V00185, V00258, V00281, V00378`) appear on page 3
  with `sustained_overconsumption`.
