-- Power BI semantic layer (friendly column names). Keys stay technical for relationships.
select driver_key, driver_id as "Driver ID", driver_name as "Driver", license_class as "License Class", tenure_years as "Tenure (years)", employment_status as "Employment Status"
from {{ ref('stg_drivers') }}
