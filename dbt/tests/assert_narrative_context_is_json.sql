select *
from {{ ref('ops_narrative_requests') }}
where not json_valid(context_json)
