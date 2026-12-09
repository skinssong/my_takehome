{{ config(materialized='view') }}

-- Fixed-width fields are parsed in Python at ingest, so this model only types
-- and renames. `normalized_station_id` maps the legacy CAN... metadata id onto
-- the CA0... id used by the observation files.
select
    station_id,
    normalized_station_id,
    latitude,
    longitude,
    elevation_m,
    province,
    name            as station_name,
    wmo_id,
    source_file,
    ingested_at
from raw.raw_stations
