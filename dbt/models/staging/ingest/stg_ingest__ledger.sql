-- One row per loaded file version in the ingestion ledger.

select
    logical_name,
    sha256,
    parser_version,
    rows_loaded,
    issues,
    run_id,
    ingested_at,
from {{ source('ingest', 'ingest_ledger') }}
