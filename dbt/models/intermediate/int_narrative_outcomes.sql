-- One row per station-day: the latest narrative outcome. Older versions are
-- collapsed so the request model can compare data, not version identifiers.

with outcomes as (
    select
        station_id,
        observation_date,
        city,
        station_name,
        narrative,
        model,
        prompt_version,
        generated_at,
        input_json,
        validation_status,
        validation_issues,
        validator_model,
        validated_at,
        attempts,
    from {{ ref('stg_narratives__daily_narrative') }}
),

ranked as (
    select
        station_id,
        observation_date,
        city,
        station_name,
        narrative,
        model,
        prompt_version,
        generated_at,
        input_json,
        validation_status,
        validation_issues,
        validator_model,
        validated_at,
        attempts,
        row_number() over (
            partition by station_id, observation_date
            order by generated_at desc
        ) as row_version,
    from outcomes
)

select
    station_id,
    observation_date,
    city,
    station_name,
    narrative,
    model,
    prompt_version,
    generated_at,
    input_json,
    validation_status,
    validation_issues,
    validator_model,
    validated_at,
    attempts,
from ranked
where row_version = 1
