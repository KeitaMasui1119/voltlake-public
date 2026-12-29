{#- Use a model's +schema as it is, without dbt's default "<target>_" prefix. -#}
{% macro generate_schema_name(custom_schema_name, node) -%}
{{ target.schema if custom_schema_name is none else custom_schema_name | trim }}
{%- endmacro %}
