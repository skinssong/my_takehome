{{ config(materialized='view') }}

-- Optional element allowlist from config. Empty means "everything the
-- inventory reports"; the empty-table case is handled at every join site.
select element
from raw.raw_element_allowlist
