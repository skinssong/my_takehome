-- One row per observation row in the raw landing table, including every
-- historical load; the intermediate layer selects the current load.

select
    station_id,
    date as observation_date,
    element,
    value,
    mflag,
    qflag,
    sflag,
    obs_time,
    file_sha256,
    ingested_at,
from {{ source('ghcnd', 'observations') }}
