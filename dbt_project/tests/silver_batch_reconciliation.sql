{% set source_month = var('source_month', none) %}
{% set batch_id = var('batch_id', 'hist_' ~ (source_month or 'all')) %}

with expected as (
    select count(*) as source_rows
    from {{ ref('int_trips_dq') }}
),
clean as (
    select count(*) as clean_rows
    from {{ ref('silver_trips') }}
    where batch_id = '{{ batch_id | replace("'", "''") }}'
),
quarantine as (
    select count(*) as quarantine_rows
    from {{ ref('silver_trips_quarantine') }}
    where batch_id = '{{ batch_id | replace("'", "''") }}'
)
select
    expected.source_rows,
    clean.clean_rows,
    quarantine.quarantine_rows
from expected
cross join clean
cross join quarantine
where expected.source_rows <> clean.clean_rows + quarantine.quarantine_rows
