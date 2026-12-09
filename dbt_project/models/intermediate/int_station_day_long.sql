{{ config(materialized='view') }}

-- One row per station-date-element after qualification. Duplicate keys, if a
-- release ever ships them, are collapsed deterministically to the largest raw
-- value; the duplicates themselves are counted in mart_data_quality.
select
    station_id,
    metro,
    station_name,
    province,
    latitude,
    longitude,
    elevation_m,
    obs_date,
    element,
    value_raw,
    value_scaled,
    unit,
    column_name,
    m_flag,
    s_flag
from {{ ref('int_observations_qualified') }}
qualify row_number() over (
    partition by station_id, obs_date, element
    order by value_raw desc
) = 1
