-- The 'ALL' row of the fleet summary must equal the sum of the department rows.
with parts as (
    select sum(fuel_cost_mad) as dep_total from {{ ref('mart_fleet_summary') }} where department_id <> 'ALL'
), total as (
    select fuel_cost_mad as all_total from {{ ref('mart_fleet_summary') }} where department_id = 'ALL'
)
select * from parts, total where abs(dep_total - all_total) > 1
