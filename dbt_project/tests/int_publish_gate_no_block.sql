select *
from {{ ref('int_publish_gate') }}
where gate_status in ('BLOCK', 'INVALID_INPUT')
