{% macro phase3_manifest_sha256_var(name) -%}
    {%- set value = var(name, none) -%}
    {%- if execute -%}
        {%- if value is not string or value | length != 64 -%}
            {{ exceptions.raise_compiler_error(
                "dbt var '" ~ name ~ "' must be a 64-character M1 SHA-256"
            ) }}
        {%- endif -%}
        {%- set remaining = namespace(value=value | lower) -%}
        {%- for character in "0123456789abcdef" -%}
            {%- set remaining.value = remaining.value | replace(character, "") -%}
        {%- endfor -%}
        {%- if remaining.value -%}
            {{ exceptions.raise_compiler_error(
                "dbt var '" ~ name ~ "' must contain only hexadecimal characters"
            ) }}
        {%- endif -%}
    {%- endif -%}
    {%- if value is none -%}
        cast(null as varchar)
    {%- else -%}
        '{{ value | upper | replace("'", "''") }}'
    {%- endif -%}
{%- endmacro %}

{% macro phase3_guard_silver_full_refresh(source_month) -%}
    {%- if flags.FULL_REFRESH -%}
        {%- set allow_full_refresh =
            var('allow_silver_full_refresh', false) | as_bool
        -%}
        {%- set first_scope_month =
            var('dq_global_scope_start')[:7]
        -%}
        {%- if not allow_full_refresh -%}
            {{ exceptions.raise_compiler_error(
                "Silver --full-refresh is destructive. Set "
                ~ "allow_silver_full_refresh: true only for the initial "
                ~ "backfill of the first month in the configured scope."
            ) }}
        {%- endif -%}
        {%- if source_month is none or source_month != first_scope_month -%}
            {{ exceptions.raise_compiler_error(
                "Silver --full-refresh is allowed only for source_month "
                ~ first_scope_month
                ~ ", the first month in dq_global_scope_start. Use a normal "
                ~ "incremental run for later months."
            ) }}
        {%- endif -%}
    {%- endif -%}
{%- endmacro %}

{% macro phase3_batch_already_loaded(
    relation,
    batch_id,
    source_month,
    source_checksum,
    zone_lookup_checksum,
    partition_column,
    dq_rule_version,
    schema_version
) -%}
    {%- if execute -%}
        {%- set escaped_batch_id = batch_id | replace("'", "''") -%}
        {%- set escaped_source_month = source_month | replace("'", "''") -%}
        {%- set escaped_source_checksum = source_checksum | upper | replace("'", "''") -%}
        {%- set escaped_zone_checksum = zone_lookup_checksum | upper | replace("'", "''") -%}
        {%- set escaped_dq_rule_version = dq_rule_version | replace("'", "''") -%}
        {%- set escaped_schema_version = schema_version | replace("'", "''") -%}
        {%- if partition_column == 'pickup_date' -%}
            {%- set partition_filter -%}
                pickup_date >= date '{{ escaped_source_month }}-01'
                and pickup_date < date_add(
                    'month', 1, date '{{ escaped_source_month }}-01'
                )
            {%- endset -%}
        {%- elif partition_column == 'source_file_month' -%}
            {%- set partition_filter =
                "source_file_month = '" ~ escaped_source_month ~ "'"
            -%}
        {%- else -%}
            {{ exceptions.raise_compiler_error(
                "Unsupported Phase 3 partition column: " ~ partition_column
            ) }}
        {%- endif -%}

        {%- set check_sql -%}
            select
                count(*) as existing_rows,
                count_if(
                    coalesce(source_checksum, '') <> '{{ escaped_source_checksum }}'
                    or coalesce(zone_lookup_checksum, '') <> '{{ escaped_zone_checksum }}'
                    or coalesce(dq_rule_version, '') <> '{{ escaped_dq_rule_version }}'
                    or coalesce(schema_version, '') <> '{{ escaped_schema_version }}'
                ) as checksum_mismatches
            from {{ relation }}
            where batch_id = '{{ escaped_batch_id }}'
              and {{ partition_filter }}
        {%- endset -%}
        {%- set result = run_query(check_sql) -%}
        {%- if result is not none and result.rows | length > 0 -%}
            {%- set existing_rows = result.rows[0][0] | int -%}
            {%- set checksum_mismatches = result.rows[0][1] | int -%}
            {%- if checksum_mismatches > 0 -%}
                {{ exceptions.raise_compiler_error(
                    "Batch " ~ batch_id ~ " already exists with a different "
                    ~ "source, zone, rule, or schema version. Stop and approve "
                    ~ "an explicit backfill."
                ) }}
            {%- endif -%}
            {{ return(existing_rows > 0) }}
        {%- endif -%}
    {%- endif -%}
    {{ return(false) }}
{%- endmacro %}

{% macro phase3_candidate_already_loaded(
    relation,
    batch_id,
    candidate_run_id
) -%}
    {%- if execute -%}
        {%- set escaped_batch_id = batch_id | replace("'", "''") -%}
        {%- set escaped_run_id = candidate_run_id | replace("'", "''") -%}
        {%- set check_sql -%}
            select count(*) as existing_rows
            from {{ relation }}
            where batch_id = '{{ escaped_batch_id }}'
              and pipeline_run_id = '{{ escaped_run_id }}'
        {%- endset -%}
        {%- set result = run_query(check_sql) -%}
        {%- if result is not none and result.rows | length > 0 -%}
            {{ return((result.rows[0][0] | int) > 0) }}
        {%- endif -%}
    {%- endif -%}
    {{ return(false) }}
{%- endmacro %}
