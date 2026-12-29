{% set source_month = var('source_month', none) %}
{% set batch_id = var('batch_id', 'hist_' ~ (source_month or 'all')) %}
{% set candidate_run_id = var('candidate_run_id', batch_id) %}

with all_dispositions as (
    select
        trip_id,
        dq_status,
        dq_rule_ids,
        dq_flag_rule_ids,
        dq_primary_reason,
        is_suspected_dup
    from {{ ref('silver_candidate_trips') }}
    where batch_id = '{{ batch_id | replace("'", "''") }}'
      and pipeline_run_id = '{{ candidate_run_id | replace("'", "''") }}'

    union all

    select
        trip_id,
        dq_status,
        dq_rule_ids,
        dq_flag_rule_ids,
        dq_primary_reason,
        is_suspected_dup
    from {{ ref('silver_candidate_trips_quarantine') }}
    where batch_id = '{{ batch_id | replace("'", "''") }}'
      and pipeline_run_id = '{{ candidate_run_id | replace("'", "''") }}'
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
    or contains(dq_rule_ids, 'DQ-DUP-01')
    or (is_suspected_dup and not contains(dq_flag_rule_ids, 'DQ-DUP-01'))
    or (not is_suspected_dup and contains(dq_flag_rule_ids, 'DQ-DUP-01'))
