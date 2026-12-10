-- One row per station and element the station reports.

with station_elements as (
    select
        station_id,
        element,
        element_description,
        unit,
        display_unit,
        scale,
        first_year,
        last_year,
    from {{ ref('int_station_elements') }}
)

select
    station_id,
    element,
    element_description,
    unit,
    display_unit,
    scale,
    first_year,
    last_year,
from station_elements
