-- Every mart row must fall inside the configured observation window, so a
-- window change in config/pipeline.yml cannot leave stale rows in the table.
select m.station_id, m.obs_date
from {{ ref('mart_daily_weather') }} m
cross join {{ ref('stg_window') }} w
where m.obs_date < w.window_start
   or m.obs_date > w.window_end
