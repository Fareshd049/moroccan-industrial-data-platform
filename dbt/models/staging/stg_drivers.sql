select
    driver_key,
    driver_id,
    full_name as driver_name,
    license_class,
    license_expiry_date,
    hire_date,
    tenure_years,
    department_key,
    employment_status
from {{ source('warehouse', 'dim_driver') }}
