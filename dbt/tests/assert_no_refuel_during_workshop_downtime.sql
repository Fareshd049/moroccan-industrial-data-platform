-- Business invariant: a vehicle cannot buy fuel while it is in the workshop.
select f.transaction_id, m.work_order_id
from {{ ref('stg_fuel_transactions') }} f
join {{ ref('stg_maintenance') }} m
  on m.vehicle_key = f.vehicle_key
 and f.transaction_ts_utc > m.opened_at_utc
 and f.transaction_ts_utc < coalesce(m.closed_at_utc, 'infinity'::timestamptz)
