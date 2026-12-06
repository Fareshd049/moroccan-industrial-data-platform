{{
  config(
    materialized='incremental',
    unique_key=['transaction_id', 'anomaly_type'],
    incremental_strategy='delete+insert'
  )
}}
-- Detected fuel anomalies with business context (investigation work list).
select
    a.transaction_id,
    a.anomaly_type,
    a.severity,
    a.transaction_date,
    to_char(a.transaction_date, 'YYYY-MM') as year_month,
    a.vehicle_id,
    v.vehicle_type,
    v.plate_number,
    dep.department_name,
    a.driver_id,
    a.metric_value,
    a.threshold,
    a.quantity_l,
    a.amount_mad,
    current_timestamp as dbt_loaded_at
from {{ ref('stg_fuel_anomalies') }} a
join {{ ref('stg_vehicles') }} v on v.vehicle_id = a.vehicle_id
join {{ ref('stg_departments') }} dep on dep.department_key = v.department_key
{% if is_incremental() %}
where a.transaction_date >= (
    select coalesce(max(transaction_date), '1900-01-01'::date) - {{ var("incremental_lookback_days") }}
    from {{ this }}
)
{% endif %}
