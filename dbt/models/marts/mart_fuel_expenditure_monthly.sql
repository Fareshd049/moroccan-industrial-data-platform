-- Fuel spend per department and month, with month-over-month variation.
with monthly as (
    select
        year_month,
        department_id,
        department_name,
        count(*) as fuel_transactions,
        round(sum(quantity_l), 1) as fuel_l,
        round(sum(amount_mad), 2) as fuel_cost_mad,
        round(sum(amount_mad) / nullif(sum(quantity_l), 0), 3) as avg_price_mad_per_l,
        sum(case when is_anomaly then amount_mad else 0 end) as anomalous_spend_mad
    from {{ ref('int_fuel_enriched') }}
    group by 1, 2, 3
)
select
    *,
    lag(fuel_cost_mad) over (partition by department_id order by year_month) as prev_month_cost_mad,
    {{ safe_divide("fuel_cost_mad - lag(fuel_cost_mad) over (partition by department_id order by year_month)",
                   "lag(fuel_cost_mad) over (partition by department_id order by year_month)", 4) }} as mom_change_pct
from monthly
