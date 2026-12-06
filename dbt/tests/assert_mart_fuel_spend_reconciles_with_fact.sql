-- Reconciliation control: the expenditure mart must add up to the fact table (no row lost or duplicated).
with mart as (select round(sum(fuel_cost_mad), 0) as total from {{ ref('mart_fuel_expenditure_monthly') }}),
     fact as (select round(sum(amount_mad), 0) as total from {{ ref('stg_fuel_transactions') }})
select mart.total as mart_total, fact.total as fact_total
from mart, fact
where abs(mart.total - fact.total) > 1
