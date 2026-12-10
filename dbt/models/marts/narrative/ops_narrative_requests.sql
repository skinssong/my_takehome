{{ config(
    materialized='view',
    contract={'enforced': true},
) }}

-- The operational interface between dbt and the narrate stage. One row per
-- station-day that still needs a Gemini call, with the weather context the
-- call will use. It is a view so a retry re-reads the current outcomes: the
-- anti-join against the application-owned outcomes table happens here, and
-- nowhere in Python.

with observations as (
    select
        fact.station_id,
        fact.observation_date,
        fact.element,
        round(fact.value_scaled, 1) as value,
        coalesce(element.display_unit, fact.unit) as display_unit,
        fact.is_flagged,
    from {{ ref('fct_daily_weather') }} as fact
    inner join {{ ref('dim_station_element') }} as element
        on fact.station_id = element.station_id
        and fact.element = element.element
),

observation_contexts as (
    select
        observations.station_id,
        observations.observation_date,
        cast(
            '{' || string_agg(
                '"' || observations.element || '":'
                || cast(
                    json_object(
                        'value', observations.value,
                        'unit', observations.display_unit,
                        'flagged', observations.is_flagged,
                    ) as varchar
                ),
                ',' order by observations.element
            ) || '}'
        as json) as observations_json,
    from observations
    group by observations.station_id, observations.observation_date
),

candidates as (
    select
        observation_contexts.station_id,
        observation_contexts.observation_date,
        station.station_name,
        cast(
            json_object(
                'station_id', observation_contexts.station_id,
                'station_name', station.station_name,
                'date', cast(observation_contexts.observation_date as varchar),
                'observations', observation_contexts.observations_json,
            ) as varchar
        ) as context_json,
    from observation_contexts
    inner join {{ ref('dim_station') }} as station
        on observation_contexts.station_id = station.station_id
),

outcomes as (
    select
        station_id,
        observation_date,
        validation_status,
        input_json,
        attempts,
    from {{ ref('int_narrative_outcomes') }}
),

reasons as (
    select
        candidates.station_id,
        candidates.observation_date,
        candidates.station_name,
        candidates.context_json,
        case
            when outcomes.station_id is null then 'missing'
            when outcomes.validation_status in ('failed', 'superseded')
                then outcomes.validation_status
            when outcomes.input_json is distinct from candidates.context_json
                then 'stale'
        end as reason,
        coalesce(outcomes.attempts, 0) as attempts,
    from candidates
    left join outcomes
        on candidates.station_id = outcomes.station_id
        and candidates.observation_date = outcomes.observation_date
)

select
    station_id,
    observation_date,
    station_name,
    context_json,
    reason,
    attempts,
from reasons
where reason is not null
    and attempts < {{ var('narrative_max_attempts', 3) }}
