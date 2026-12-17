{#
    Custom schema routing macro for NYC Taxi Data Platform (dbt-athena):
      - prod target  -> routes strictly to the custom schema if specified,
                        otherwise defaults to 'nyc_taxi_gold' (without prefixing).
      - non-prod/dev -> routes all models strictly to 'nyc_taxi_sandbox' to prevent
                        polluting production Glue Data Catalog databases.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if target.name == 'prod' -%}
        {%- if custom_schema_name is none -%}
            nyc_taxi_gold
        {%- else -%}
            {{ custom_schema_name | trim }}
        {%- endif -%}
    {%- else -%}
        nyc_taxi_sandbox
    {%- endif -%}
{%- endmacro %}
