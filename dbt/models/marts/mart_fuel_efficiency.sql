-- Consumption efficiency per department, vehicle type and month.
-- Ratios are weighted (sum of litres / sum of km), never averages of ratios.
select
    year_month,
    department_id,
    department_name,
    vehicle_type,
    vehicle_category,
    count(distinct vehicle_id) as vehicles,
    round(sum(distance_km), 1) as distance_km,
    round(sum(engine_hours), 1) as engine_hours,
    round(sum(fuel_l), 1) as fuel_l,
    round(sum(fuel_cost_mad), 2) as fuel_cost_mad,
    case when vehicle_category = 'road'
         then round(sum(fuel_l) / nullif(sum(distance_km), 0) * 100, 2) end as fuel_l_per_100km,
    case when vehicle_category = 'equipment'
         then round(sum(fuel_l) / nullif(sum(engine_hours), 0), 2) end as fuel_l_per_hour,
    round(sum(nominal_consumption * case when vehicle_category = 'road' then distance_km else engine_hours end)
          / nullif(sum(case when vehicle_category = 'road' then distance_km else engine_hours end), 0), 2)
        as weighted_nominal_consumption,
    round(sum(fuel_l) / nullif(sum(nominal_consumption
          * case when vehicle_category = 'road' then distance_km / 100 else engine_hours end), 0), 3)
        as consumption_vs_nominal
from {{ ref('int_vehicle_monthly') }}
group by 1, 2, 3, 4, 5
