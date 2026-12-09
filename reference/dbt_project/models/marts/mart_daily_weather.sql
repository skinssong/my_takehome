-- depends_on: {{ ref('int_element_catalog') }}
{% set elements = element_columns() %}

{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key=['station_id', 'obs_date'],
    on_schema_change='sync_all_columns'
) }}

-- One row per station-day, one column per element discovered from
-- int_element_catalog at compile time. Column names, units and divisors all
-- come from config/pipeline.yml; no element list is written in this file.
--
-- Incremental design: the model is a table keyed on (station_id, obs_date).
-- Each run re-reads the trailing 7 days of int_station_day_long, dbt deletes
-- those keys from the target and inserts the fresh rows, so a late correction
-- to an observation propagates without rebuilding the full history.
with long as (
    select * from {{ ref('int_station_day_long') }}
    {% if is_incremental() %}
    where obs_date >= (
        select coalesce(max(obs_date), date '1900-01-01') from {{ this }}
    ) - interval 7 day
    {% endif %}
),

station_days as (
    select distinct
        station_id,
        obs_date,
        metro,
        station_name,
        province,
        latitude,
        longitude,
        elevation_m
    from long
)

select
    d.station_id,
    d.obs_date,
    d.metro,
    d.station_name,
    d.province,
    d.latitude,
    d.longitude,
    d.elevation_m,
    {% for element in elements %}
    max(case when l.element = '{{ element.element }}' then l.value_scaled end)
        as {{ element.column_name }}{{ "," if not loop.last else "" }}
    {% endfor %}
from station_days d
left join long l
    on l.station_id = d.station_id
   and l.obs_date = d.obs_date
group by all
