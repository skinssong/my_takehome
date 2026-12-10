-- One row per station and element in the raw inventory, including every
-- historical load; the intermediate layer selects the current load.

select
    station_id,
    element,
    first_year,
    last_year,
    file_sha256,
    ingested_at,
from {{ source('ghcnd', 'inventory') }}
