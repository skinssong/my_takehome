{{ config(materialized='view') }}

-- The qualification gate. A row survives only when it belongs to a configured
-- target, carries no quality flag, has a real value, falls inside the configured
-- window, and passes the optional element allowlist. Units are applied here so
-- every downstream model speaks degrees Celsius, millimetres and metres/second.
with observations as (
    select * from {{ ref('stg_observations') }}
),

stations as (
    select * from {{ ref('stg_stations') }}
),

targets as (
    select * from {{ ref('stg_targets') }}
),

units as (
    select * from {{ ref('stg_element_units') }}
),

allowlist as (
    select * from {{ ref('stg_element_allowlist') }}
),

obs_window as (
    select * from {{ ref('stg_window') }}
)

select
    o.station_id,
    t.metro,
    s.station_name,
    s.province,
    s.latitude,
    s.longitude,
    s.elevation_m,
    s.wmo_id,
    o.obs_date,
    o.element,
    o.value                                   as value_raw,
    coalesce(u.divisor, 1)                    as divisor,
    coalesce(u.unit, 'raw')                   as unit,
    o.value / coalesce(u.divisor, 1)          as value_scaled,
    coalesce(u.column_name, lower(o.element)) as column_name,
    o.m_flag,
    o.q_flag,
    o.s_flag,
    o.obs_time,
    o.source_file,
    o.ingested_at
from observations o
inner join targets t
    on t.station_id = o.station_id
inner join stations s
    on s.normalized_station_id = o.station_id
left join units u
    on u.element = o.element
cross join obs_window w
where o.q_flag is null
  and o.value is not null
  and o.obs_date between w.window_start and w.window_end
  and (
      not exists (select 1 from allowlist)
      or o.element in (select element from allowlist)
  )
