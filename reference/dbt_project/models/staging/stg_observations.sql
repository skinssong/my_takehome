{{ config(materialized='view') }}

-- One row per station-date-element as delivered by GHCN. Flags are trimmed,
-- the YYYYMMDD string becomes a DATE, and the GHCN missing sentinel (read from
-- config) becomes NULL. No date window or quality filter here: this view is the
-- faithful staged copy, and qualification happens in the intermediate layer.
with config as (
    select
        max(case when key = 'missing_value_threshold' then value end)::bigint
            as missing_value_threshold
    from raw.raw_config
)

select
    trim(o.station_id)                            as station_id,
    try_strptime(trim(o.obs_date), '%Y%m%d')::date as obs_date,
    trim(o.element)                               as element,
    case
        when o.value is null then null
        when o.value <= config.missing_value_threshold then null
        else o.value
    end                                           as value,
    nullif(trim(o.m_flag), '')                    as m_flag,
    nullif(trim(o.q_flag), '')                    as q_flag,
    nullif(trim(o.s_flag), '')                    as s_flag,
    nullif(trim(o.obs_time), '')                  as obs_time,
    o.source_file,
    o.ingested_at
from raw.raw_observations o
cross join config
