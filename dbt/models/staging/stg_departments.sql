select
    department_key,
    department_id,
    department_name,
    cost_center
from {{ source('warehouse', 'dim_department') }}
