-- One row per loaded file version, with row-level issue counts from the
-- quality schema.

with versions as (
    select
        logical_name,
        sha256,
        parser_version,
        rows_loaded,
        issues,
        run_id,
        ingested_at,
        is_current,
    from {{ ref('int_source_versions') }}
),

issues as (
    select
        logical_name,
        sha256,
        ingested_at,
        count(*) as issue_rows,
        count(distinct rule) as distinct_rules,
    from {{ ref('stg_quality__issues') }}
    group by 1, 2, 3
)

select
    versions.logical_name,
    versions.sha256,
    versions.parser_version,
    versions.rows_loaded,
    versions.issues,
    versions.run_id,
    versions.ingested_at,
    versions.is_current,
    coalesce(issues.issue_rows, 0) as issue_rows,
    coalesce(issues.distinct_rules, 0) as distinct_rules,
from versions
left join issues
    on versions.logical_name = issues.logical_name
    and versions.sha256 = issues.sha256
    and versions.ingested_at = issues.ingested_at
