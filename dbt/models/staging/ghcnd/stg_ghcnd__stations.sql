-- One row per station row in the raw landing table, including every
-- historical load; the intermediate layer selects the current load.

select
    station_id,
    latitude,
    longitude,
    elevation,
    state,
    name,
    gsn_flag,
    wmo_id,
    file_sha256,
    ingested_at,
from {{ source('ghcnd', 'stations') }}
