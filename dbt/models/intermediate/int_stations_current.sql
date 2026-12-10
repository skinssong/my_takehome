-- Current station metadata for the stations in the current observation loads.

with stations as (
    select
        station_id,
        latitude,
        longitude,
        elevation,
        state,
        name,
        gsn_flag,
        wmo_id,
        file_sha256,
        ingested_at,
    from {{ ref('stg_ghcnd__stations') }}
),

countries as (
    select
        country_code,
        country_name,
        file_sha256,
        ingested_at,
    from {{ ref('stg_ghcnd__countries') }}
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
),

current_stations as (
    select
        stations.station_id,
        stations.name as station_name,
        stations.state,
        left(stations.station_id, 2) as country_code,
        stations.latitude,
        stations.longitude,
        stations.elevation as elevation_m,
        stations.gsn_flag,
        stations.wmo_id,
    from stations
    inner join versions
        on stations.file_sha256 = versions.sha256
        and stations.ingested_at = versions.ingested_at
        and versions.logical_name = 'ghcnd-stations.txt'
    inner join targets
        on stations.station_id = targets.station_id
),

current_countries as (
    select
        countries.country_code,
        countries.country_name,
    from countries
    inner join versions
        on countries.file_sha256 = versions.sha256
        and countries.ingested_at = versions.ingested_at
        and versions.logical_name = 'ghcnd-countries.txt'
)

select
    current_stations.station_id,
    current_stations.station_name,
    current_stations.state,
    current_stations.country_code,
    current_countries.country_name,
    current_stations.latitude,
    current_stations.longitude,
    current_stations.elevation_m,
    current_stations.gsn_flag,
    current_stations.wmo_id,
from current_stations
left join current_countries
    on current_stations.country_code = current_countries.country_code
