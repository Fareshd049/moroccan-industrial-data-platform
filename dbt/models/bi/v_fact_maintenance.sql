-- Power BI semantic layer (friendly column names). Keys stay technical for relationships.
select work_order_id, opened_date_key as date_key, vehicle_key, workshop_location_key, department_key, maintenance_type as "Maintenance Type", category as "Category", priority as "Priority", work_order_status as "Status", external_garage as "External Garage", downtime_hours as "Downtime (h)", labor_cost_mad as "Labor Cost (MAD)", parts_cost_mad as "Parts Cost (MAD)", total_cost_mad as "Total Cost (MAD)"
from {{ ref('stg_maintenance') }}
