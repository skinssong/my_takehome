-- Daily narrative coverage: what was produced and validated per day, next to
-- how many station-days are still pending.

with outcomes as (
    select
        observation_date,
        validation_status,
        generated_at,
    from {{ ref('int_narrative_outcomes') }}
),

outcome_counts as (
    select
        observation_date,
        count(*) filter (where validation_status = 'passed') as passed,
        count(*) filter (where validation_status = 'failed') as failed,
        count(*) filter (where validation_status = 'superseded') as superseded,
        max(generated_at) as last_generated_at,
    from outcomes
    group by observation_date
),

pending as (
    select
        observation_date,
        count(*) as pending,
    from {{ ref('ops_narrative_requests') }}
    group by observation_date
),

dates as (
    select observation_date from outcome_counts
    union
    select observation_date from pending
)

select
    dates.observation_date,
    coalesce(outcome_counts.passed, 0) as passed,
    coalesce(outcome_counts.failed, 0) as failed,
    coalesce(outcome_counts.superseded, 0) as superseded,
    coalesce(pending.pending, 0) as pending,
    outcome_counts.last_generated_at,
from dates
left join outcome_counts
    on dates.observation_date = outcome_counts.observation_date
left join pending
    on dates.observation_date = pending.observation_date
order by dates.observation_date desc
