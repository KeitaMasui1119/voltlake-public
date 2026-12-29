{#- MWh of a day from half-hour average MW values: each slot is MW * 0.5 h. -#}
{% macro half_hour_mwh(mw) -%}
cast(round(sum({{ mw }}) * 0.5, 3) as double)
{%- endmacro %}

{#-
  A signed MW value split into its positive and negative side, both as positive
  numbers. A null stays null: DuckDB's greatest() would turn it into 0.
-#}
{% macro positive_part(mw) -%}
case when {{ mw }} is not null then greatest({{ mw }}, 0) end
{%- endmacro %}

{% macro negative_part(mw) -%}
case when {{ mw }} is not null then greatest(-{{ mw }}, 0) end
{%- endmacro %}
