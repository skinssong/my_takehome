{{ config(materialized='view') }}

select
    max(case when key = 'window_start' then value end)::date as window_start,
    max(case when key = 'window_end' then value end)::date   as window_end
from raw.raw_config
