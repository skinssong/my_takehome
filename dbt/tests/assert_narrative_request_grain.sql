select
    station_id,
    observation_date,
    count(*) as row_count,
from {{ ref('ops_narrative_requests') }}
group by station_id, observation_date
having count(*) > 1
