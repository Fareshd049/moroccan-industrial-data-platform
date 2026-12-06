-- Fuel purchases enriched with vehicle, department, station and calendar attributes.
select
    f.transaction_id,
    f.transaction_date,
    d.year_month,
    d.is_working_day,
    d.is_ramadan,
    v.vehicle_id,
    v.vehicle_type,
    v.vehicle_category,
    v.nominal_consumption,
    dep.department_id,
    dep.department_name,
    s.city as station_city,
    s.region as station_region,
    s.location_type as station_type,
    f.fuel_type,
    f.quantity_l,
    f.unit_price_mad,
    f.amount_mad,
    f.distance_since_prev_km,
    f.hours_since_prev,
    f.consumption_l_per_100km,
    f.consumption_l_per_hour,
    f.is_assigned_driver,
    f.is_anomaly,
    f.anomaly_types
from {{ ref('stg_fuel_transactions') }} f
join {{ ref('stg_dates') }} d on d.date_key = f.date_key
join {{ ref('stg_vehicles') }} v on v.vehicle_key = f.vehicle_key
join {{ ref('stg_departments') }} dep on dep.department_key = f.department_key
left join {{ ref('stg_locations') }} s on s.location_key = f.station_location_key
