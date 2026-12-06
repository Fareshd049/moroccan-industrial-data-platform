-- Availability and reliability per vehicle over the whole history.
with totals as (
    select
        vehicle_id,
        vehicle_type,
        vehicle_category,
        department_name,
        sum(days_in_service) as days_in_service,
        sum(downtime_days) as downtime_days,
        sum(operating_days) as operating_days,
        sum(downtime_hours) as downtime_hours,
        sum(breakdowns) as breakdowns,
        sum(work_orders) as work_orders,
        sum(maintenance_cost_mad) as maintenance_cost_mad
    from {{ ref('int_vehicle_monthly') }}
    group by 1, 2, 3, 4
)
select
    *,
    {{ safe_divide("days_in_service - downtime_days", "days_in_service") }} as availability_rate,
    {{ safe_divide("operating_days", "days_in_service - downtime_days") }} as utilization_rate,
    -- MTBF in operating days between breakdowns (NULL when no breakdown)
    {{ safe_divide("operating_days", "nullif(breakdowns, 0)", 1) }} as mtbf_operating_days,
    rank() over (order by downtime_days desc) as downtime_rank
from totals
