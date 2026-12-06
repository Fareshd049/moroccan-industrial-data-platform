-- Vehicle x month KPIs with fleet attributes (basis for most marts).
select
    k.vehicle_id,
    k.year_month,
    k.month_start,
    v.vehicle_type,
    v.vehicle_category,
    v.make,
    v.model_year,
    v.vehicle_age_years,
    dep.department_id,
    dep.department_name,
    k.days_in_service,
    k.operating_days,
    k.downtime_days,
    k.utilization_rate,
    k.availability_rate,
    k.operations,
    k.distance_km,
    k.engine_hours,
    k.tonne_km,
    k.fuel_l,
    k.fuel_cost_mad,
    k.fuel_transactions,
    k.fuel_l_per_100km,
    k.fuel_l_per_hour,
    k.nominal_consumption,
    -- consumption vs manufacturer nominal (road: L/100km, equipment: L/h)
    {{ safe_divide("coalesce(k.fuel_l_per_100km, k.fuel_l_per_hour)", "k.nominal_consumption", 3) }}
        as consumption_vs_nominal,
    k.work_orders,
    k.breakdowns,
    k.maintenance_cost_mad,
    k.downtime_hours,
    k.anomalous_transactions,
    k.fuel_cost_mad + k.maintenance_cost_mad as operating_cost_mad
from {{ ref('stg_kpi_vehicle_monthly') }} k
join {{ ref('stg_vehicles') }} v on v.vehicle_key = k.vehicle_key
join {{ ref('stg_departments') }} dep on dep.department_key = v.department_key
