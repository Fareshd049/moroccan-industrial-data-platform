-- Every accepted fuel transaction must satisfy amount = quantity x unit price (1 MAD tolerance).
select transaction_id, quantity_l, unit_price_mad, amount_mad
from {{ ref('stg_fuel_transactions') }}
where abs(quantity_l * unit_price_mad - amount_mad) > 1.0
