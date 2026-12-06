-- Power BI semantic layer (friendly column names). Keys stay technical for relationships.
select transaction_id, date_key, vehicle_key, driver_key, station_location_key, department_key, fuel_type as "Fuel Type", quantity_l as "Litres", unit_price_mad as "Unit Price (MAD)", amount_mad as "Amount (MAD)", distance_since_prev_km as "Km Since Previous Fill", consumption_l_per_100km as "L/100km", consumption_l_per_hour as "L/h", is_anomaly as "Is Anomaly", anomaly_types as "Anomaly Types", is_assigned_driver as "Assigned Driver"
from {{ ref('stg_fuel_transactions') }}
