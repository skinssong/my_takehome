{{ config(materialized='view') }}

select code, name, source_file, ingested_at
from raw.raw_countries
