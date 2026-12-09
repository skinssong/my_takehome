-- Every configured target must appear in the mart. Adding a sixth city to
-- config/pipeline.yml without ingesting it fails here rather than shipping a
-- silently incomplete warehouse.
select t.station_id, t.metro
from {{ ref('stg_targets') }} t
where not exists (
    select 1
    from {{ ref('mart_daily_weather') }} m
    where m.station_id = t.station_id
)
