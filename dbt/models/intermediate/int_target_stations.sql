-- Stations present in the current observation loads. This is the
-- configuration-driven station universe, not the full GHCN station list.

with observations as (
    select
        station_id,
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

targets as (
    select distinct
        observations.station_id
    from observations
    inner join versions
        on observations.station_id = versions.logical_name
        and observations.file_sha256 = versions.sha256
        and observations.ingested_at = versions.ingested_at
)

select
    station_id,
from targets
