{{ config(
    materialized='view',
    alias='nhat_huy__int_publish_gate'
) }}

{% set batch_id = var('batch_id', 'hist_all') %}
{% set source_month = var('source_month', '') %}
{% set resolved_mode = var('batch_mode', none) %}
{% if resolved_mode is none %}
    {% if batch_id.startswith('daily_') %}
        {% set resolved_mode = 'daily' %}
    {% else %}
        {% set resolved_mode = 'monthly' %}
    {% endif %}
{% endif %}

with counts as (
    select
        count(*) as raw_batch_count,
        count(*) as batch_raw_count,
        count_if(is_dq_evaluation_row) as in_scope_raw_count,
        count_if(dq_status = 'QUARANTINE') as dq_quarantine_unique_count,
        count_if(dq_status <> 'CORE_CLEAN') as disposition_quarantine_count,
        count_if(dq_status = 'CORE_CLEAN') as clean_count,
        count_if(dq_status = 'SCOPE_EXCLUDED') as scope_excluded_count,
        count_if(is_core_null_fk_bad) as core_null_fk_bad_rows,
        count_if(is_pickup_null) as pu_null_count,
        count_if(is_dropoff_null) as do_null_count,
        count_if(is_distance_null) as dist_null_count,
        count_if(is_location_invalid) as loc_invalid_count
    from {{ ref('int_trips_dq') }}
),
rates as (
    select
        *,
        '{{ resolved_mode | replace("'", "''") }}' as batch_mode,
        '{{ source_month | replace("'", "''") }}' as source_month,
        100.0 * disposition_quarantine_count
            / nullif(raw_batch_count, 0) as quarantine_rate_pct,
        100.0 * core_null_fk_bad_rows
            / nullif(raw_batch_count, 0) as core_null_fk_rate_pct
    from counts
)
select
    *,
    case
        when raw_batch_count = 0 or in_scope_raw_count = 0 then 'INVALID_INPUT'
        when core_null_fk_rate_pct > 1 then 'BLOCK'
        when batch_mode = 'daily' and source_month = '2025-05' and quarantine_rate_pct > 15 then 'BLOCK'
        when not (batch_mode = 'daily' and source_month = '2025-05') and quarantine_rate_pct > 10 then 'BLOCK'
        when quarantine_rate_pct > 7 then 'WARNING'
        else 'PASS'
    end as gate_status
from rates
