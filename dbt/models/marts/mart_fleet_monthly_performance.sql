{{
  config(
    materialized='incremental',
    unique_key=['vehicle_id', 'year_month'],
    incremental_strategy='delete+insert',
    on_schema_change='append_new_columns'
  )
}}
-- Vehicle x month fleet performance. Incremental: only the most recent months are
-- recomputed (look-back window absorbs late fuel/maintenance records).
select
    *,
    {{ safe_divide("fuel_cost_mad", "nullif(distance_km, 0)", 3) }} as fuel_cost_per_km_mad,
    {{ safe_divide("operating_cost_mad", "nullif(distance_km, 0)", 3) }} as operating_cost_per_km_mad,
    current_timestamp as dbt_loaded_at
from {{ ref('int_vehicle_monthly') }}
{% if is_incremental() %}
where month_start >= (
    select coalesce(max(month_start), '1900-01-01'::date) - interval '{{ var("incremental_lookback_days") }} days'
    from {{ this }}
)
{% endif %}
