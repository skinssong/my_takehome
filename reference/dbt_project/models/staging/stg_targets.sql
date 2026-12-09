{{ config(materialized='view') }}

-- The configured station list, loaded from config/pipeline.yml into raw at
-- ingest. Every downstream station filter joins this table rather than naming
-- a station in SQL.
select station_id, metro, ingested_at
from raw.raw_targets
