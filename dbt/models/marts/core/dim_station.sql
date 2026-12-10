-- One row per target station, with its country metadata.

with stations as (
    select
        station_id,
        station_name,
        state,
        country_code,
        country_name,
        latitude,
        longitude,
        elevation_m,
        gsn_flag,
        wmo_id,
    from {{ ref('int_stations_current') }}
)

select
    station_id,
    station_name,
    state,
    country_code,
    country_name,
    latitude,
    longitude,
    elevation_m,
    gsn_flag,
    wmo_id,
from stations
