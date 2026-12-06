-- Power BI semantic layer (friendly column names). Keys stay technical for relationships.
select location_key, location_id as "Location ID", location_name as "Location", location_type as "Location Type", city as "City", region as "Region", latitude as "Latitude", longitude as "Longitude"
from {{ ref('stg_locations') }}
