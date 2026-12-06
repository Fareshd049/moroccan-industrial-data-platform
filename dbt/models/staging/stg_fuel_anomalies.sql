select
    transaction_id,
    anomaly_type,
    severity,
    vehicle_id,
    driver_id,
    transaction_date,
    metric_value,
    threshold,
    quantity_l,
    amount_mad
from {{ source('warehouse', 'fuel_anomalies') }}
