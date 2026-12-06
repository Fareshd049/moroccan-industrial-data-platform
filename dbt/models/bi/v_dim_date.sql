-- Power BI semantic layer (friendly column names). Keys stay technical for relationships.
select date_key, full_date as "Date", year as "Year", quarter as "Quarter", month as "Month Number", month_name as "Month", year_month as "Year Month", iso_week as "ISO Week", day_name as "Weekday", is_weekend as "Is Weekend", is_public_holiday as "Is Public Holiday", is_ramadan as "Is Ramadan", is_working_day as "Is Working Day"
from {{ ref('stg_dates') }}
