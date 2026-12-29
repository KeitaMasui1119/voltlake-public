{#-
  The slot (hour, half hour) that holds a day's highest or lowest value; the
  earliest one on a tie, so that a rebuild gives the same answer.
-#}
{% macro slot_of_max(value, slot) -%}
cast(first({{ slot }} order by {{ value }} desc nulls last, {{ slot }} asc) as integer)
{%- endmacro %}

{% macro slot_of_min(value, slot) -%}
cast(first({{ slot }} order by {{ value }} asc nulls last, {{ slot }} asc) as integer)
{%- endmacro %}
