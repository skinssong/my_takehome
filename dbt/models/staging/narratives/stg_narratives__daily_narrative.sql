-- The application-owned narrative outcomes, normalized to one row per
-- station-day. Guarded because on a fresh warehouse the table does not exist
-- until the narrate stage has run once.

{% set outcomes = source('narratives', 'daily_narrative') %}

{% if relation_exists(outcomes) %}
select
    station_id,
    cast(observation_date as date) as observation_date,
    city,
    station_name,
    narrative,
    model,
    cast(prompt_version as integer) as prompt_version,
    cast(generated_at as timestamp) as generated_at,
    input_json,
    validation_status,
    validation_issues,
    validator_model,
    cast(validated_at as timestamp) as validated_at,
    {% if relation_has_column(outcomes, 'attempts') %}
    cast(attempts as integer) as attempts,
    {% else %}
    cast(0 as integer) as attempts,
    {% endif %}
from {{ outcomes }}
{% else %}
select
    cast(null as varchar) as station_id,
    cast(null as date) as observation_date,
    cast(null as varchar) as city,
    cast(null as varchar) as station_name,
    cast(null as varchar) as narrative,
    cast(null as varchar) as model,
    cast(null as integer) as prompt_version,
    cast(null as timestamp) as generated_at,
    cast(null as varchar) as input_json,
    cast(null as varchar) as validation_status,
    cast(null as varchar) as validation_issues,
    cast(null as varchar) as validator_model,
    cast(null as timestamp) as validated_at,
    cast(0 as integer) as attempts,
where false
{% endif %}
