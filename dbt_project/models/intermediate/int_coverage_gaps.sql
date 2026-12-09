{{ config(materialized='view') }}

-- Inventory promises versus what the observation files actually contain. This
-- is where the 2026 inventory end date meets 2024 observations for four of the
-- five stations, and where Vancouver's longer history shows up.
with obs_window as (
    select * from {{ ref('stg_window') }}
),

catalog as (
    select * from {{ ref('int_element_catalog') }}
),

observed as (
    select
        station_id,
        element,
        min(obs_date)            as observed_first_date,
        max(obs_date)            as observed_last_date,
        count(distinct obs_date) as observed_days
    from {{ ref('int_station_day_long') }}
    group by station_id, element
)

select
    c.station_id,
    c.metro,
    c.element,
    c.inventory_first_year,
    c.inventory_last_year,
    o.observed_first_date,
    o.observed_last_date,
    coalesce(o.observed_days, 0)                    as observed_days,
    date_diff('day', w.window_start, w.window_end) + 1 as days_in_window,
    greatest(
        date_diff('day', w.window_start, w.window_end) + 1
            - coalesce(o.observed_days, 0),
        0
    )                                               as missing_days,
    -- Inventory says data runs to inventory_last_year; observations stop here.
    case
        when o.observed_last_date is null then true
        else year(o.observed_last_date) < c.inventory_last_year
    end                                             as inventory_extends_past_observations,
    case
        when o.observed_last_date is null then true
        else o.observed_last_date < w.window_end
    end                                             as observations_end_before_window_end,
    coalesce(date_diff('day', o.observed_last_date, w.window_end), 0)
                                                    as days_short_of_window_end
from catalog c
cross join obs_window w
left join observed o
    on o.station_id = c.station_id
   and o.element = c.element
