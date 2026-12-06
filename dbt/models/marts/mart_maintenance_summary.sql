-- Maintenance cost and downtime by department, vehicle type, maintenance type and month.
select
    year_month,
    department_id,
    department_name,
    vehicle_type,
    maintenance_type,
    count(*) as work_orders,
    sum(case when work_order_status = 'in_progress' then 1 else 0 end) as open_work_orders,
    sum(case when external_garage then 1 else 0 end) as external_repairs,
    round(sum(total_cost_mad), 2) as total_cost_mad,
    round(sum(parts_cost_mad), 2) as parts_cost_mad,
    round(sum(labor_cost_mad), 2) as labor_cost_mad,
    round(avg(total_cost_mad), 2) as avg_cost_per_work_order_mad,
    round(sum(downtime_hours), 1) as downtime_hours,
    -- MTTR: mean time to repair (closed work orders only)
    round(avg(downtime_hours) filter (where work_order_status = 'closed'), 2) as mttr_hours
from {{ ref('int_maintenance_enriched') }}
group by 1, 2, 3, 4, 5
