{{ config(materialized='table') }}

-- Quality at the station x element grain, scoped to the configured window.
-- raw_* counts describe the staged source, qualified_rows describes what
-- survived the gate, and the coverage columns compare observations with the
-- window length. tmax_lt_tmin_days is a station-level cross-element check, so
-- it is populated on the TMAX row only and NULL elsewhere.
with obs_window as (
    select
        window_start,
        window_end,
        date_diff('day', window_start, window_end) + 1 as days_in_window
    from {{ ref('stg_window') }}
),

raw_counts as (
    select
        o.station_id,
        o.element,
        count(*)                                     as raw_rows,
        count(*) filter (where o.q_flag is not null) as qflag_rows,
        count(*) filter (where o.value is null)      as null_value_rows
    from {{ ref('stg_observations') }} o
    cross join obs_window w
    where o.obs_date between w.window_start and w.window_end
    group by o.station_id, o.element
),

qualified_counts as (
    select
        station_id,
        element,
        count(*)                 as qualified_rows,
        count(distinct obs_date) as days_observed
    from {{ ref('int_station_day_long') }}
    group by station_id, element
),

duplicate_counts as (
    select
        station_id,
        element,
        count(*) - count(distinct obs_date) as duplicate_rows
    from {{ ref('int_observations_qualified') }}
    group by station_id, element
),

station_checks as (
    select
        station_id,
        count(*) filter (where tmax_c < tmin_c) as tmax_lt_tmin_days
    from {{ ref('mart_daily_weather') }}
    group by station_id
)

select
    c.station_id,
    c.metro,
    c.element,
    c.column_name,
    c.unit,
    coalesce(r.raw_rows, 0)          as raw_rows,
    coalesce(r.qflag_rows, 0)        as qflag_rows,
    coalesce(r.null_value_rows, 0)   as null_value_rows,
    coalesce(q.qualified_rows, 0)    as qualified_rows,
    coalesce(d.duplicate_rows, 0)    as duplicate_rows,
    coalesce(q.days_observed, 0)     as days_observed,
    w.days_in_window,
    round(
        coalesce(q.days_observed, 0)::double / w.days_in_window, 4
    )                                as day_coverage_pct,
    case
        when c.element = 'TMAX' then s.tmax_lt_tmin_days
    end                              as tmax_lt_tmin_days,
    c.inventory_first_year,
    c.inventory_last_year,
    c.first_observed,
    c.last_observed,
    c.has_observations
from {{ ref('int_element_catalog') }} c
cross join obs_window w
left join raw_counts r
    on r.station_id = c.station_id
   and r.element = c.element
left join qualified_counts q
    on q.station_id = c.station_id
   and q.element = c.element
left join duplicate_counts d
    on d.station_id = c.station_id
   and d.element = c.element
left join station_checks s
    on s.station_id = c.station_id
