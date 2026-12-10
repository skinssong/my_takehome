-- One row per country in the raw lookup, including every historical load;
-- the intermediate layer selects the current load.

select
    code as country_code,
    name as country_name,
    file_sha256,
    ingested_at,
from {{ source('ghcnd', 'countries') }}
