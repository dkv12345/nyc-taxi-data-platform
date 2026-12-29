select
    source_file,
    source_file_month,
    dq_status,
    dq_rule_ids,
    dq_primary_reason
from {{ ref('int_trips_dq') }}
where
    (
        dq_status = 'CORE_CLEAN'
        and (
            cardinality(dq_rule_ids) <> 0
            or dq_primary_reason is not null
        )
    )
    or (
        dq_status = 'QUARANTINE'
        and (
            cardinality(dq_rule_ids) = 0
            or dq_primary_reason is null
        )
    )
    or (
        dq_status = 'SCOPE_EXCLUDED'
        and (
            not is_scope_out
            or cardinality(dq_rule_ids) <> 1
            or not contains(dq_rule_ids, 'DQ-SCP-01')
        )
    )
    or is_common_clean <> (dq_status = 'CORE_CLEAN')
    or is_quarantined <> (dq_status = 'QUARANTINE')
    or is_scope_excluded <> (dq_status = 'SCOPE_EXCLUDED')
    or dq_rule_count <> cardinality(dq_rule_ids)
    or (is_fare_eligible and (not is_common_clean or not is_financial_payment_eligible or has_negative_amount))
    or (is_revenue_eligible and not is_fare_eligible)
    or (is_tip_eligible and not is_revenue_eligible)
    or (is_card_tip_eligible and not is_tip_eligible)
    or (is_performance_eligible and not is_common_clean)
    or contains(dq_rule_ids, 'DQ-DUP-01')
    or (is_suspected_dup and not contains(dq_flag_rule_ids, 'DQ-DUP-01'))
    or (
        is_performance_eligible
        and (
            is_distance_outlier
            or is_duration_outlier
            or is_speed_outlier
        )
    )
