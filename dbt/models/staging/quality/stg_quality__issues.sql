-- One row per parsing issue recorded against a landed file version.

select
    logical_name,
    sha256,
    line_number,
    rule,
    detail,
    ingested_at,
from {{ source('quality', 'issues') }}
