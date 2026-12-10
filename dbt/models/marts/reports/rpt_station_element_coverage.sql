-- One row per station and element, comparing observed days with the days the
-- inventory says were possible inside the reporting window.

with elements as (
    select
        station_id,
        element,
        element_description,
        unit,
        first_year,
        last_year,
    from {{ ref('dim_station_element') }}
),

stations as (
    select
        station_id,
        station_name,
    from {{ ref('dim_station') }}
),

observed as (
    select
        station_id,
        element,
        count(distinct observation_date) as observed_days,
    from {{ ref('fct_daily_weather') }}
    group by 1, 2
),

bounds as (
    select
        station_id,
        element,
        element_description,
        unit,
        first_year,
        last_year,
        greatest(
            cast('{{ var("window_start") }}' as date),
            make_date(first_year, 1, 1)
        ) as coverage_start,
        least(
            cast('{{ var("window_end") }}' as date),
            make_date(last_year, 12, 31)
        ) as coverage_end,
    from elements
),

coverage as (
    select
        bounds.station_id,
        bounds.element,
        bounds.element_description,
        bounds.unit,
        bounds.first_year,
        bounds.last_year,
        bounds.coverage_start,
        bounds.coverage_end,
        greatest(
            date_diff('day', bounds.coverage_start, bounds.coverage_end) + 1,
            0
        ) as expected_days,
        coalesce(observed.observed_days, 0) as observed_days,
    from bounds
    left join observed
        on bounds.station_id = observed.station_id
        and bounds.element = observed.element
)

select
    coverage.station_id,
    stations.station_name,
    coverage.element,
    coverage.element_description,
    coverage.unit,
    coverage.first_year,
    coverage.last_year,
    coverage.coverage_start,
    coverage.coverage_end,
    coverage.expected_days,
    coverage.observed_days,
    case
        when coverage.expected_days > 0
            then round(
                cast(coverage.observed_days as double) / coverage.expected_days,
                4
            )
    end as coverage_pct,
from coverage
inner join stations
    on coverage.station_id = stations.station_id
