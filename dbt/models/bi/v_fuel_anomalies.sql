-- Power BI semantic layer (friendly column names). Keys stay technical for relationships.
select transaction_id, anomaly_type as "Anomaly Type", severity as "Severity", transaction_date as "Date", year_month as "Year Month", vehicle_id as "Vehicle ID", plate_number as "Plate", vehicle_type as "Vehicle Type", department_name as "Department", metric_value as "Metric", threshold as "Threshold", quantity_l as "Litres", amount_mad as "Amount (MAD)"
from {{ ref('mart_fuel_anomalies') }}
