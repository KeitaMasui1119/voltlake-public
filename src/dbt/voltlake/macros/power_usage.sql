{#-
  The Hokuriku tables hold Okinawa's report for 2020-04-01..2025-12-12: over the
  14,894 hours that OCCTO also publishes, 96% are within 10 MW of Okinawa's
  demand and none are of Hokuriku's (docs/design/gold-dbt.md). Drop the rule once
  those days are loaded again in silver.
-#}
{% macro keep_reported_by(area) -%}
{% if area == 'hokuriku' %}and target_date > date '2025-12-12'{% endif %}
{%- endmacro %}
