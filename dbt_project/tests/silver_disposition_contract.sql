with all_dispositions as (
    select
        trip_id,
        dq_status,
        dq_rule_ids,
        dq_primary_reason,
        is_duplicate_candidate
    from {{ ref('silver_trips') }}

    union all

    select
        trip_id,
        dq_status,
        dq_rule_ids,
        dq_primary_reason,
        is_duplicate_candidate
    from {{ ref('silver_trips_quarantine') }}
)
select *
from all_dispositions
where
    (dq_status = 'CORE_CLEAN' and (
        cardinality(dq_rule_ids) <> 0 or dq_primary_reason is not null
    ))
    or (dq_status = 'QUARANTINE' and (
        cardinality(dq_rule_ids) = 0 or dq_primary_reason is null
    ))
    or (dq_status = 'SCOPE_EXCLUDED' and (
        cardinality(dq_rule_ids) <> 1
        or not contains(dq_rule_ids, 'DQ-SCP-01')
        or dq_primary_reason is null
    ))
    or (is_duplicate_candidate and (
        dq_status <> 'QUARANTINE'
        or not contains(dq_rule_ids, 'DQ-DUP-01')
        or dq_primary_reason is null
    ))
    or (not is_duplicate_candidate and contains(dq_rule_ids, 'DQ-DUP-01'))
