{{ config(materialized='view') }}

-- The compile-time element catalog: every configured target joined to every
-- element ghcnd-inventory.txt says it reports, with the observed coverage
-- attached. The mart's column list is read from here, so element selection is
-- metadata-driven end to end.
with targets as (
    select * from {{ ref('stg_targets') }}
),

stations as (
    select * from {{ ref('stg_stations') }}
),

inventory as (
    select * from {{ ref('stg_inventory') }}
),

units as (
    select * from {{ ref('stg_element_units') }}
),

allowlist as (
    select * from {{ ref('stg_element_allowlist') }}
),

observed as (
    select
        station_id,
        element,
        min(obs_date)          as first_observed,
        max(obs_date)          as last_observed,
        count(*)               as observed_rows,
        count(distinct obs_date) as observed_days
    from {{ ref('int_station_day_long') }}
    group by station_id, element
)

select distinct
    t.station_id,
    t.metro,
    i.element,
    i.first_year                                  as inventory_first_year,
    i.last_year                                   as inventory_last_year,
    coalesce(u.column_name, lower(i.element))     as column_name,
    coalesce(u.unit, 'raw')                       as unit,
    coalesce(u.divisor, 1)                        as divisor,
    u.ordinal,
    o.first_observed,
    o.last_observed,
    coalesce(o.observed_rows, 0)                  as observed_rows,
    coalesce(o.observed_days, 0)                  as observed_days,
    coalesce(o.observed_rows, 0) > 0              as has_observations
from targets t
inner join stations s
    on s.normalized_station_id = t.station_id
inner join inventory i
    on i.normalized_station_id = t.station_id
left join units u
    on u.element = i.element
left join observed o
    on o.station_id = t.station_id
   and o.element = i.element
where (
    not exists (select 1 from allowlist)
    or i.element in (select element from allowlist)
)
