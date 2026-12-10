-- Fails when an unflagged daily maximum is below the same day's minimum.

select
    station_id,
    observation_date,
    max(case when element = 'TMAX' then value_raw end) as tmax_raw,
    max(case when element = 'TMIN' then value_raw end) as tmin_raw,
from {{ ref('fct_daily_weather') }}
where element in ('TMAX', 'TMIN')
    and coalesce(qflag, '') = ''
group by 1, 2
having max(case when element = 'TMAX' then value_raw end)
    < max(case when element = 'TMIN' then value_raw end)
