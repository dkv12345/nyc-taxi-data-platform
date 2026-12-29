{{ config(
    materialized='view',
    alias='nhat_huy__silver_trips_quarantine'
) }}

-- Compatibility view over the single atomic publication snapshot.
select *
from {{ source('silver_published', 'snapshot') }}
where publication_disposition = 'QUARANTINE'
   or publication_disposition = 'SCOPE_EXCLUDED'
