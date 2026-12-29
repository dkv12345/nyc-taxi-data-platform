{{ config(
    materialized='view',
    alias='nhat_huy__silver_trips'
) }}

-- Compatibility view over the single atomic publication snapshot.
-- The snapshot pointer is swapped once for both retained and quarantined rows.
select *
from {{ source('silver_published', 'snapshot') }}
where publication_disposition = 'CLEAN'
