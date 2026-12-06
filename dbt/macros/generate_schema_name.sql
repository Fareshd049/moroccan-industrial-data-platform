{#
  Use the configured custom schema *as is* (marts, bi, dbt_staging...) instead of
  dbt's default "<target_schema>_<custom_schema>". The schemas and the read-only
  grants are created by the Postgres init script, so names must match exactly.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
