-- Power BI semantic layer (friendly column names). Keys stay technical for relationships.
select department_key, department_id as "Department ID", department_name as "Department", cost_center as "Cost Center"
from {{ ref('stg_departments') }}
