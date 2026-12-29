{% set source_month = var('source_month', none) %}
{% if execute and source_month is none %}
    {{ exceptions.raise_compiler_error(
        "Silver candidate models require source_month so the matching M1 checksum is unambiguous"
    ) }}
{% endif %}
{% set batch_id = var('batch_id', 'hist_' ~ (source_month or 'all')) %}
{% set candidate_run_id = var('candidate_run_id', batch_id) %}
{% set schema_version = var('schema_version') %}
{% set source_checksum = var('source_checksum') %}
{% set zone_lookup_checksum = var('zone_lookup_checksum') %}
{% set source_checksum_sql = phase3_manifest_sha256_var('source_checksum') %}
{% set zone_lookup_checksum_sql = phase3_manifest_sha256_var('zone_lookup_checksum') %}
{% set candidate_already_loaded = false %}
{% if execute and is_incremental() %}
    {% set candidate_already_loaded = phase3_candidate_already_loaded(
        this,
        batch_id,
        candidate_run_id
    ) %}
{% endif %}

{{ config(
    materialized='incremental',
    alias='nhat_huy__silver_candidate_trips_quarantine',
    external_location='s3://nyc-taxi-data-platform-central-2026/sandbox/nhat-huy/silver/candidates/quarantine/silver_trips_quarantine/data/',
    table_type='hive',
    format='parquet',
    incremental_strategy='append',
    partitioned_by=['pipeline_run_id', 'source_file_month'],
    on_schema_change='append_new_columns'
) }}

with disposed as (
    select
        dq.*,
        case
            when dq.dq_status = 'SCOPE_EXCLUDED' then dq.dq_primary_reason
        end as dq_scope_reason,
        cast('{{ batch_id | replace("'", "''") }}' as varchar(32)) as batch_id,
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
                    cast(raw_row_occurrence as varchar)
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
    disposed.dup_signature,
    disposed.trip_id_rank,
    disposed.is_suspected_dup,
    disposed.is_duplicate_candidate,
    disposed.is_pickup_null,
    disposed.is_dropoff_null,
    disposed.is_distance_null,
    disposed.is_scope_out,
    disposed.is_in_scope,
    disposed.is_dq_evaluation_row,
    disposed.is_source_month_mismatch,
    disposed.is_source_month_valid,
    disposed.is_time_invalid,
    disposed.is_distance_invalid,
    disposed.is_location_null,
    disposed.is_location_unmatched,
    disposed.is_location_invalid,
    disposed.is_core_null_fk_bad,
    disposed.dq_rule_ids,
    disposed.dq_quarantine_reason_codes,
    disposed.dq_flag_rule_ids,
    disposed.dq_flag_reason_codes,
    disposed.all_dq_rule_ids,
    disposed.dq_reason_code_array,
    disposed.dq_reason_codes,
    disposed.dq_brd_reason_codes,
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
    disposed.is_rare_passenger,
    disposed.is_passenger_anomaly,
    disposed.is_flex_fare_null,
    disposed.is_five_null_columns,
    disposed.is_dst_window,
    disposed.is_ratecode_unknown,
    disposed.is_financial_payment_eligible,
    disposed.has_negative_amount,
    disposed.is_high_amount,
    disposed.is_distance_outlier,
    disposed.is_duration_outlier,
    disposed.is_speed_outlier,
    disposed.is_distance_valid,
    disposed.is_duration_valid,
    disposed.is_speed_valid,
    disposed.pickup_date_local,
    disposed.pickup_hour_local,
    disposed.is_fare_eligible,
    disposed.is_revenue_eligible,
    disposed.is_tip_eligible,
    disposed.is_card_tip_eligible,
    disposed.is_card_tip_rate_eligible,
    disposed.is_recon_missing,
    disposed.is_reconciled,
    disposed.is_recon_mismatch,
    disposed.is_performance_eligible,
    disposed.dq_scope_reason,
    disposed.batch_id,
    disposed.schema_version,
    {{ source_checksum_sql }} as source_checksum,
    {{ zone_lookup_checksum_sql }} as zone_lookup_checksum,
    cast(current_timestamp as timestamp) as loaded_at,
    cast('{{ candidate_run_id | replace("'", "''") }}' as varchar(128)) as pipeline_run_id,
    disposed.source_file_month
from disposed
{% if candidate_already_loaded %}
where false
{% endif %}
