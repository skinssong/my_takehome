-- Element availability for the target stations, from the current inventory.
-- This is the metadata that drives element selection downstream.

with inventory as (
    select
        station_id,
        element,
        first_year,
        last_year,
        file_sha256,
        ingested_at,
    from {{ ref('stg_ghcnd__inventory') }}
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
    select
        station_id,
    from {{ ref('int_target_stations') }}
)

select
    inventory.station_id,
    inventory.element,
    inventory.first_year,
    inventory.last_year,
from inventory
inner join versions
    on inventory.file_sha256 = versions.sha256
    and inventory.ingested_at = versions.ingested_at
    and versions.logical_name = 'ghcnd-inventory.txt'
inner join targets
    on inventory.station_id = targets.station_id
