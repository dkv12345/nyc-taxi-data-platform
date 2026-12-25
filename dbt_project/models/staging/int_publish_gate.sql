{{ config(
    materialized='view',
    alias='nhat_huy__int_publish_gate'
) }}

with counts as (
    select
        count(*) as batch_raw_count,
        count_if(is_dq_evaluation_row) as in_scope_raw_count,
        count_if(
            is_dq_evaluation_row and dq_status = 'QUARANTINE'
        ) as dq_quarantine_unique_count,
        count_if(dq_status = 'CORE_CLEAN') as clean_count,
        count_if(dq_status = 'SCOPE_EXCLUDED') as scope_excluded_count
    from {{ ref('int_trips_dq') }}
),
rates as (
    select
        *,
        100.0 * dq_quarantine_unique_count
            / nullif(in_scope_raw_count, 0) as quarantine_rate_pct
    from counts
)
select
    *,
    case
        when in_scope_raw_count = 0 then 'INVALID_INPUT'
        when quarantine_rate_pct >= 10 then 'BLOCK'
        when quarantine_rate_pct > 5 then 'WARNING'
        else 'PASS'
    end as gate_status
from rates
