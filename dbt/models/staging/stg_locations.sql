select
    location_key,
    location_id,
    location_name,
    location_type,
    city,
    region,
    latitude,
    longitude,
    location_type in ('fuel_station', 'fuel_depot') as is_fuel_station
from {{ source('warehouse', 'dim_location') }}
