-- Power BI semantic layer (friendly column names). Keys stay technical for relationships.
select v.vehicle_key, v.vehicle_id as "Vehicle ID", v.plate_number as "Plate", v.vehicle_type as "Vehicle Type", v.vehicle_category as "Category", v.make as "Make", v.model as "Model", v.model_year as "Model Year", v.vehicle_age_years as "Age (years)", v.fuel_type as "Fuel Type", v.tank_capacity_l as "Tank (L)", v.nominal_consumption as "Nominal Consumption", v.consumption_unit as "Consumption Unit", d.department_name as "Department", v.vehicle_status as "Status"
from {{ ref('stg_vehicles') }} v
left join {{ ref('stg_departments') }} d on d.department_key = v.department_key
