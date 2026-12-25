with previous_may_batch as (
    select batch_id
    from {{ ref('silver_trips') }}
    where batch_id = 'hist_2025-05'

    union all

    select batch_id
    from {{ ref('silver_trips_quarantine') }}
    where batch_id = 'hist_2025-05'
)
select batch_id
from previous_may_batch
