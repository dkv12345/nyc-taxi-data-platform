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
        'pickup_date',
        var('dq_rule_version'),
        schema_version
    ) %}
{% endif %}

{{ config(
    materialized='incremental',
    alias='nhat_huy__silver_trips',
    external_location='s3://nyc-taxi-data-platform-central-2026/sandbox/nhat-huy/silver/silver_trips/data/',
    table_type='hive',
    format='parquet',
    incremental_strategy='append',
    partitioned_by=['pickup_date'],
    on_schema_change='append_new_columns'
) }}

select
    dq.*,
    cast('{{ batch_id | replace("'", "''") }}' as varchar(16)) as batch_id,
    '{{ schema_version | replace("'", "''") }}' as schema_version,
    {{ source_checksum_sql }} as source_checksum,
    {{ zone_lookup_checksum_sql }} as zone_lookup_checksum,
    '{{ invocation_id }}' as pipeline_run_id,
    cast(current_timestamp as timestamp) as loaded_at,
    cast(dq.pickup_datetime as date) as pickup_date
from {{ ref('int_trips_dq') }} as dq
where dq.dq_status = 'CORE_CLEAN'
{% if batch_already_loaded %}
  and false
{% endif %}
