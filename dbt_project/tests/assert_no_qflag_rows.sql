-- Every qualified observation must carry an empty quality flag. If the gate in
-- int_observations_qualified ever lets one through, this returns rows and dbt
-- fails the build.
select station_id, obs_date, element, q_flag
from {{ ref('int_observations_qualified') }}
where q_flag is not null
