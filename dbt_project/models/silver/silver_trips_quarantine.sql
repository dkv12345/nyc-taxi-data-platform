{% set source_month = var('source_month', none) %}
{% if execute and source_month is none %}
    {{ exceptions.raise_compiler_error(
        "Silver models require source_month so the matching M1 checksum is unambiguous"
    ) }}
{% endif %}
{{ phase3_guard_silver_full_refresh(source_month) }}
{% set batch_id = var('batch_id', 'hist_' ~ (source_month or 'all')) %}
{% set schema_version = var('schema_version') %}
{% set source_checksum = var('source_checksum') %}
{% set zone_lookup_checksum = var('zone_lookup_checksum') %}
{% set source_checksum_sql = phase3_manifest_sha256_var('source_checksum') %}
{% set zone_lookup_checksum_sql = phase3_manifest_sha256_var('zone_lookup_checksum') %}
{% set batch_already_loaded = false %}
{% if execute and is_incremental() %}
    {% set batch_already_loaded = phase3_batch_already_loaded(
        this,
        batch_id,
        source_month,
        source_checksum,
        zone_lookup_checksum,
        'source_file_month',
        var('dq_rule_version'),
        schema_version
    ) %}
{% endif %}

{{ config(
    materialized='incremental',
    alias='nhat_huy__silver_trips_quarantine',
    external_location='s3://nyc-taxi-data-platform-central-2026/sandbox/nhat-huy/silver/quarantine/silver_trips_quarantine/data/',
    table_type='hive',
    format='parquet',
    incremental_strategy='append',
    partitioned_by=['source_file_month'],
    on_schema_change='append_new_columns'
) }}

with disposed as (
    select
        dq.*,
        case
            when dq.dq_status = 'SCOPE_EXCLUDED' then dq.dq_primary_reason
        end as dq_scope_reason,
        cast('{{ batch_id | replace("'", "''") }}' as varchar(16)) as batch_id,
        '{{ schema_version | replace("'", "''") }}' as schema_version
    from {{ ref('int_trips_dq') }} as dq
    where dq.dq_status <> 'CORE_CLEAN'
)
select
    to_hex(
        sha256(
            to_utf8(
                concat(
                    trip_id,
                    '|',
                    coalesce(source_file, ''),
                    '|',
                    cast(trip_id_rank as varchar)
                )
            )
        )
    ) as quarantine_record_id,
    disposed.vendor_id,
    disposed.pickup_datetime,
    disposed.dropoff_datetime,
    disposed.passenger_count,
    disposed.trip_distance_mile,
    disposed.rate_code_id,
    disposed.store_and_fwd_flag,
    disposed.pu_location_id,
    disposed.do_location_id,
    disposed.payment_type,
    disposed.fare_amount,
    disposed.extra,
    disposed.mta_tax,
    disposed.tip_amount,
    disposed.tolls_amount,
    disposed.improvement_surcharge,
    disposed.total_amount,
    disposed.congestion_surcharge,
    disposed.airport_fee,
    disposed.cbd_congestion_fee,
    disposed.source_file,
    disposed.pu_lookup_location_id,
    disposed.do_lookup_location_id,
    disposed.trip_distance_km,
    disposed.trip_duration_min,
    disposed.pickup_special_zone_type,
    disposed.dropoff_special_zone_type,
    disposed.trip_speed_kmh,
    disposed.special_zone_type,
    disposed.trip_id,
    disposed.trip_id_rank,
    disposed.is_duplicate_candidate,
    disposed.is_pickup_null,
    disposed.is_scope_out,
    disposed.is_dq_evaluation_row,
    disposed.is_source_month_mismatch,
    disposed.is_time_invalid,
    disposed.is_distance_invalid,
    disposed.is_location_null,
    disposed.is_location_unmatched,
    disposed.dq_rule_ids,
    disposed.dq_reason_codes,
    disposed.dq_primary_reason,
    disposed.dq_status,
    disposed.dq_rule_count,
    disposed.dq_rule_version,
    disposed.is_common_clean,
    disposed.is_quarantined,
    disposed.is_scope_excluded,
    disposed.is_special_zone,
    disposed.is_special_pickup_zone,
    disposed.is_special_dropoff_zone,
    disposed.is_zero_passenger,
    disposed.is_five_null_columns,
    disposed.has_negative_amount,
    disposed.is_distance_outlier,
    disposed.is_duration_outlier,
    disposed.is_speed_outlier,
    disposed.is_fare_eligible,
    disposed.is_revenue_eligible,
    disposed.is_tip_eligible,
    disposed.is_card_tip_eligible,
    disposed.is_card_tip_rate_eligible,
    disposed.is_reconciled,
    disposed.is_performance_eligible,
    disposed.dq_scope_reason,
    disposed.batch_id,
    disposed.schema_version,
    {{ source_checksum_sql }} as source_checksum,
    {{ zone_lookup_checksum_sql }} as zone_lookup_checksum,
    '{{ invocation_id }}' as pipeline_run_id,
    cast(current_timestamp as timestamp) as loaded_at,
    disposed.source_file_month
from disposed
{% if batch_already_loaded %}
where false
{% endif %}
