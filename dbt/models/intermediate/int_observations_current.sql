-- Current observations in the reporting window, limited to the elements each
-- station reports in the inventory.

with observations as (
    select
        station_id,
        observation_date,
        element,
        value,
        mflag,
        qflag,
        sflag,
        obs_time,
        file_sha256,
        ingested_at,
    from {{ ref('stg_ghcnd__observations') }}
),

versions as (
    select
        logical_name,
        sha256,
        ingested_at,
    from {{ ref('int_source_versions') }}
    where is_current
),

inventory as (
    select
        station_id,
        element,
    from {{ ref('int_inventory_current') }}
)

select
    observations.station_id,
    observations.observation_date,
    observations.element,
    observations.value,
    observations.mflag,
    observations.qflag,
    observations.sflag,
    observations.obs_time,
    observations.file_sha256,
    observations.ingested_at,
from observations
inner join versions
    on observations.station_id = versions.logical_name
    and observations.file_sha256 = versions.sha256
    and observations.ingested_at = versions.ingested_at
inner join inventory
    on observations.station_id = inventory.station_id
    and observations.element = inventory.element
where observations.observation_date between cast('{{ var("window_start") }}' as date)
    and cast('{{ var("window_end") }}' as date)
