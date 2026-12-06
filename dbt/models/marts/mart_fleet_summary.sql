-- Headline fleet KPIs per department plus a fleet-wide total row (department_id = 'ALL').
select
    coalesce(department_id, 'ALL') as department_id,
    coalesce(department_name, 'Whole fleet') as department_name,
    count(distinct vehicle_id) as vehicles,
    round(sum(distance_km), 0) as distance_km,
    round(sum(fuel_l), 0) as fuel_l,
    round(sum(fuel_cost_mad), 2) as fuel_cost_mad,
    round(sum(maintenance_cost_mad), 2) as maintenance_cost_mad,
    round(sum(fuel_l) filter (where vehicle_category = 'road')
          / nullif(sum(distance_km) filter (where vehicle_category = 'road'), 0) * 100, 2) as road_fuel_l_per_100km,
    {{ safe_divide("sum(operating_days)", "sum(days_in_service - downtime_days)") }} as utilization_rate,
    {{ safe_divide("sum(days_in_service - downtime_days)", "sum(days_in_service)") }} as availability_rate,
    sum(downtime_days) as downtime_days,
    sum(breakdowns) as breakdowns,
    sum(anomalous_transactions) as anomalous_transactions,
    min(month_start) as period_start,
    max(month_start) as period_end
from {{ ref('int_vehicle_monthly') }}
group by grouping sets ((department_id, department_name), ())
