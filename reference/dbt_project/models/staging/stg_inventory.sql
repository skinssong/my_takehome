{{ config(materialized='view') }}

-- Which elements each station reports, and for what years. This is the
-- metadata-driven element catalog that replaces any hardcoded element list.
select
    station_id,
    normalized_station_id,
    latitude,
    longitude,
    element,
    first_year,
    last_year,
    source_file,
    ingested_at
from raw.raw_inventory
