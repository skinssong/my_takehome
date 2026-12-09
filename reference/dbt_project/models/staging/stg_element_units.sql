{{ config(materialized='view') }}

-- Element code -> output column, divisor and display unit, from config. The
-- ordinal preserves the order elements are declared in config/pipeline.yml so
-- the mart's columns come out in a readable order.
select element, column_name, divisor, unit, ordinal
from raw.raw_element_units
order by ordinal
