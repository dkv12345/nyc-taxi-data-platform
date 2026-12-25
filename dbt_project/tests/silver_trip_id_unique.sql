select trip_id
from {{ ref('silver_trips') }}
group by trip_id
having count(*) > 1
