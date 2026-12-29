{% set source_month = var('source_month', none) %}
{% set batch_id = var('batch_id', 'hist_' ~ (source_month or 'all')) %}
{% set candidate_run_id = var('candidate_run_id', batch_id) %}

with expected as (
    select count(*) as source_rows
    from {{ ref('int_trips_dq') }}
),
clean as (
    select count(*) as clean_rows
    from {{ ref('silver_candidate_trips') }}
    where batch_id = '{{ batch_id | replace("'", "''") }}'
      and pipeline_run_id = '{{ candidate_run_id | replace("'", "''") }}'
),
quarantine as (
    select count(*) as quarantine_rows
    from {{ ref('silver_candidate_trips_quarantine') }}
    where batch_id = '{{ batch_id | replace("'", "''") }}'
      and pipeline_run_id = '{{ candidate_run_id | replace("'", "''") }}'
)
select
    expected.source_rows,
    clean.clean_rows,
    quarantine.quarantine_rows
from expected
cross join clean
cross join quarantine
where expected.source_rows <> clean.clean_rows + quarantine.quarantine_rows
