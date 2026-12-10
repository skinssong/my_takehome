-- Fails when the fact table is not unique on its station, date, element grain.

select
    station_id,
    observation_date,
    element,
    count(*) as row_count,
from {{ ref('fct_daily_weather') }}
group by 1, 2, 3
having count(*) > 1
