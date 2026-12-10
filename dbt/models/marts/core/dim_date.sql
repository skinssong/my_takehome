-- One row per calendar day in the reporting window.

with date_spine as (
    {{ date_spine(var('window_start'), var('window_end')) }}
)

select
    date_day,
    extract(year from date_day) as year,
    extract(quarter from date_day) as quarter,
    extract(month from date_day) as month,
    strftime(date_day, '%B') as month_name,
    extract(day from date_day) as day_of_month,
    dayofweek(date_day) as day_of_week,
    dayname(date_day) as day_name,
    dayofweek(date_day) in (0, 6) as is_weekend,
    case
        when extract(month from date_day) in (12, 1, 2) then 'winter'
        when extract(month from date_day) in (3, 4, 5) then 'spring'
        when extract(month from date_day) in (6, 7, 8) then 'summer'
        else 'autumn'
    end as season,
from date_spine
