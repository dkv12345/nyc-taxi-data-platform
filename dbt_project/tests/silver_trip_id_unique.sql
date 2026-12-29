{% set source_month = var('source_month', none) %}
{% set batch_id = var('batch_id', 'hist_' ~ (source_month or 'all')) %}
{% set candidate_run_id = var('candidate_run_id', batch_id) %}

select trip_id
from {{ ref('silver_candidate_trips') }}
where batch_id = '{{ batch_id | replace("'", "''") }}'
  and pipeline_run_id = '{{ candidate_run_id | replace("'", "''") }}'
group by trip_id
having count(*) > 1
