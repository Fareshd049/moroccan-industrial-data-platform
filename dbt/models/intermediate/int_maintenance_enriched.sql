select
    m.work_order_id,
    d.full_date as opened_date,
    d.year_month,
    v.vehicle_id,
    v.vehicle_type,
    v.vehicle_category,
    v.vehicle_age_years,
    dep.department_id,
    dep.department_name,
    w.location_name as workshop,
    m.maintenance_type,
    m.category,
    m.priority,
    m.work_order_status,
    m.external_garage,
    m.downtime_hours,
    m.labor_hours,
    m.labor_cost_mad,
    m.parts_cost_mad,
    m.total_cost_mad
from {{ ref('stg_maintenance') }} m
join {{ ref('stg_dates') }} d on d.date_key = m.opened_date_key
join {{ ref('stg_vehicles') }} v on v.vehicle_key = m.vehicle_key
join {{ ref('stg_departments') }} dep on dep.department_key = m.department_key
left join {{ ref('stg_locations') }} w on w.location_key = m.workshop_location_key
