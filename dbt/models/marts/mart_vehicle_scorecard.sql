-- One row per vehicle: cost, efficiency and reliability, ranked within its vehicle type.
with agg as (
    select
        vehicle_id,
        vehicle_type,
        vehicle_category,
        department_name,
        max(vehicle_age_years) as vehicle_age_years,
        sum(distance_km) as distance_km,
        sum(engine_hours) as engine_hours,
        sum(fuel_l) as fuel_l,
        sum(fuel_cost_mad) as fuel_cost_mad,
        sum(maintenance_cost_mad) as maintenance_cost_mad,
        sum(operating_cost_mad) as operating_cost_mad,
        sum(anomalous_transactions) as anomalous_transactions,
        sum(breakdowns) as breakdowns,
        {{ safe_divide("sum(operating_days)", "sum(days_in_service - downtime_days)") }} as utilization_rate,
        max(nominal_consumption) as nominal_consumption
    from {{ ref('int_vehicle_monthly') }}
    group by 1, 2, 3, 4
)
select
    *,
    case when vehicle_category = 'road' then round(fuel_l / nullif(distance_km, 0) * 100, 2)
         else round(fuel_l / nullif(engine_hours, 0), 2) end as actual_consumption,
    round(case when vehicle_category = 'road' then fuel_l / nullif(distance_km, 0) * 100
               else fuel_l / nullif(engine_hours, 0) end / nullif(nominal_consumption, 0), 3) as consumption_vs_nominal,
    round(operating_cost_mad / nullif(case when vehicle_category = 'road' then distance_km else engine_hours end, 0), 2)
        as operating_cost_per_unit_mad,
    rank() over (
        partition by vehicle_type
        order by operating_cost_mad / nullif(case when vehicle_category = 'road' then distance_km else engine_hours end, 0)
    ) as cost_efficiency_rank_in_type
from agg
