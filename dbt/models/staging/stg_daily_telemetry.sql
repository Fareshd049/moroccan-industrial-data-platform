select
    vehicle_id,
    event_date,
    pings,
    active_hours,
    telemetry_km,
    avg_moving_speed_kmh,
    max_speed_kmh,
    speeding_pings,
    max_engine_temp_c,
    overheat_pings
from {{ source('warehouse', 'agg_vehicle_daily_telemetry') }}
