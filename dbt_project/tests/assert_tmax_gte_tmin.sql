-- TMAX must be greater than or equal to TMIN on every station-day. The column
-- names come from config/pipeline.yml's element unit map.
select station_id, obs_date, tmax_c, tmin_c
from {{ ref('mart_daily_weather') }}
where tmax_c is not null
  and tmin_c is not null
  and tmax_c < tmin_c
