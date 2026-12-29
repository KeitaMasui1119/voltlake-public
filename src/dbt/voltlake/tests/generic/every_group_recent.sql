{#-
  Like recent_within, for each group (area, company) on its own. Fails with the
  groups whose newest date is more than `days` before the as_of_date var.
-#}
{% test every_group_recent(model, group_column, date_column, days) %}
select {{ group_column }}, max({{ date_column }}) as newest_date
from {{ model }}
group by {{ group_column }}
having max({{ date_column }}) < date '{{ var("as_of_date") }}' - {{ days }}
{% endtest %}
