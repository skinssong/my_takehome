{{ config(materialized='table') }}

-- One row per configured target: metadata, the element set its inventory
-- reports, and how much of that set the warehouse actually holds.
with catalog as (
    select * from {{ ref('int_element_catalog') }}
),

stations as (
    select * from {{ ref('stg_stations') }}
),

day_counts as (
    select
        station_id,
        count(*)         as days_in_mart,
        min(obs_date)    as first_mart_date,
        max(obs_date)    as last_mart_date
    from {{ ref('mart_daily_weather') }}
    group by station_id
),

coverage as (
    select
        station_id,
        metro,
        count(*)                                        as elements_in_inventory,
        count(*) filter (where has_observations)        as elements_observed,
        string_agg(element, ',' order by element)       as elements,
        min(first_observed) filter (where has_observations) as first_observed_date,
        max(last_observed)  filter (where has_observations) as last_observed_date
    from catalog
    group by station_id, metro
)

select
    c.station_id,
    c.metro,
    s.station_name,
    s.province,
    s.latitude,
    s.longitude,
    s.elevation_m,
    s.wmo_id,
    c.elements_in_inventory,
    c.elements_observed,
    c.elements,
    c.first_observed_date,
    c.last_observed_date,
    coalesce(d.days_in_mart, 0) as days_in_mart,
    d.first_mart_date,
    d.last_mart_date
from coverage c
inner join stations s
    on s.normalized_station_id = c.station_id
left join day_counts d
    on d.station_id = c.station_id
