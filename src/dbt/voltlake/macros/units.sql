{#- The demand files count in 万kW (10,000 kW), which is 10 MW. -#}
{% macro mw_from_10k_kw(value) -%}
{{ value }} * 10
{%- endmacro %}
