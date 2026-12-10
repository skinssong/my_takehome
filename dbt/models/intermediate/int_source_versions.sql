-- One row per loaded file version; marks the latest load per logical file.

with ledger as (
    select
        logical_name,
        sha256,
        parser_version,
        rows_loaded,
        issues,
        run_id,
        ingested_at,
    from {{ ref('stg_ingest__ledger') }}
),

ranked as (
    select
        logical_name,
        sha256,
        parser_version,
        rows_loaded,
        issues,
        run_id,
        ingested_at,
        row_number() over (
            partition by logical_name
            order by ingested_at desc, parser_version desc
        ) = 1 as is_current,
    from ledger
)

select
    logical_name,
    sha256,
    parser_version,
    rows_loaded,
    issues,
    run_id,
    ingested_at,
    is_current,
from ranked
