{% set source_month = var('source_month', none) %}
{% set batch_id = var('batch_id', 'hist_' ~ (source_month or 'all')) %}
{% set candidate_run_id = var('candidate_run_id', batch_id) %}

select *
from (
    select source_checksum, zone_lookup_checksum, schema_version
    from {{ ref('silver_candidate_trips') }}
    where batch_id = '{{ batch_id | replace("'", "''") }}'
      and pipeline_run_id = '{{ candidate_run_id | replace("'", "''") }}'

    union all

    select source_checksum, zone_lookup_checksum, schema_version
    from {{ ref('silver_candidate_trips_quarantine') }}
    where batch_id = '{{ batch_id | replace("'", "''") }}'
      and pipeline_run_id = '{{ candidate_run_id | replace("'", "''") }}'
) as manifest_metadata
where
    not regexp_like(source_checksum, '^[A-Fa-f0-9]{64}$')
    or not regexp_like(zone_lookup_checksum, '^[A-Fa-f0-9]{64}$')
    or schema_version is null
