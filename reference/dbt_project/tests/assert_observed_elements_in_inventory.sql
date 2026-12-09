-- An observed element must be one the station's inventory claims to report.
-- Otherwise the metadata-driven element catalog is lying about the data.
select o.station_id, o.element
from (
    select distinct station_id, element
    from {{ ref('int_station_day_long') }}
) o
where not exists (
    select 1
    from {{ ref('stg_inventory') }} i
    where i.normalized_station_id = o.station_id
      and i.element = o.element
)
