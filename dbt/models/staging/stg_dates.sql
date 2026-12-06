select
    date_key,
    full_date,
    year,
    quarter,
    month,
    month_name,
    year_month,
    iso_week,
    day_of_week,
    day_name,
    is_weekend,
    is_public_holiday,
    is_ramadan,
    not (is_weekend or is_public_holiday) as is_working_day
from {{ source('warehouse', 'dim_date') }}
