-- Power BI semantic layer (friendly column names). Keys stay technical for relationships.
select operation_id, date_key, vehicle_key, driver_key, department_key, origin_location_key, destination_location_key, operation_type as "Operation Type", cargo_type as "Cargo", operation_status as "Status", trip_count as "Trips", distance_km as "Distance (km)", engine_hours as "Engine Hours", load_tonnes as "Load (t)", tonne_km as "Tonne-km", duration_hours as "Duration (h)"
from {{ ref('stg_vehicle_operations') }}
