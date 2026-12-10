-- Station and element availability enriched with the element's description,
-- unit, and raw-to-native scale.

with inventory as (
    select
        station_id,
        element,
        first_year,
        last_year,
    from {{ ref('int_inventory_current') }}
),

elements as (
    select
        element,
        element_description,
        unit,
        display_unit,
        scale,
    from {{ ref('stg_ghcnd__elements') }}
)

select
    inventory.station_id,
    inventory.element,
    coalesce(elements.element_description, 'Unknown element') as element_description,
    coalesce(elements.unit, 'unknown') as unit,
    coalesce(elements.display_unit, elements.unit, 'unknown') as display_unit,
    coalesce(elements.scale, 1) as scale,
    inventory.first_year,
    inventory.last_year,
from inventory
left join elements
    on inventory.element = elements.element
