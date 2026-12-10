-- One row per GHCN element code from the static reference seed.

with elements as (
    select
        element,
        description,
        unit,
        display_unit,
        scale,
    from {{ ref('ghcnd_elements') }}
)

select
    element,
    description as element_description,
    unit,
    display_unit,
    cast(scale as double) as scale,
from elements
