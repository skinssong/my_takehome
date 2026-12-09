-- (station_id, obs_date) is the mart's grain and its incremental key. It must
-- be unique after the pivot, including on a second incremental run.
select station_id, obs_date, count(*) as row_count
from {{ ref('mart_daily_weather') }}
group by station_id, obs_date
having count(*) > 1
