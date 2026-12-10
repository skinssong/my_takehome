-- One row per station, day, and element. The fact stays long so element
-- selection remains metadata-driven; reports aggregate it.

{{ config(
    materialized='incremental',
    unique_key=['station_id', 'observation_date', 'element'],
    incremental_strategy='delete+insert',
    on_schema_change='sync_all_columns',
) }}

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
    from {{ ref('int_observations_current') }}
),

elements as (
    select
        station_id,
        element,
        unit,
        scale,
    from {{ ref('dim_station_element') }}
),

weather as (
    select
        observations.station_id,
        observations.observation_date,
        observations.element,
        observations.value as value_raw,
        observations.value * elements.scale as value_scaled,
        elements.unit,
        observations.mflag,
        observations.qflag,
        observations.sflag,
        observations.obs_time,
        coalesce(observations.qflag, '') <> ''
        or coalesce(observations.mflag, '') <> '' as is_flagged,
        observations.file_sha256,
        observations.ingested_at,
    from observations
    inner join elements
        on observations.station_id = elements.station_id
        and observations.element = elements.element
)

select
    station_id,
    observation_date,
    element,
    value_raw,
    value_scaled,
    unit,
    mflag,
    qflag,
    sflag,
    obs_time,
    is_flagged,
    file_sha256,
    ingested_at,
from weather
{% if is_incremental() %}
where observation_date >= (
    select max(observation_date) - interval 7 day from {{ this }}
)
{% endif %}
