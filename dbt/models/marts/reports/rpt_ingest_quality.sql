-- One row per loaded file version, with row-level issue counts.

with ingest_quality as (
    select
        logical_name,
        sha256,
        parser_version,
        rows_loaded,
        issues,
        run_id,
        ingested_at,
        is_current,
        issue_rows,
        distinct_rules,
    from {{ ref('int_ingest_quality') }}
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
    issue_rows,
    distinct_rules,
from ingest_quality
