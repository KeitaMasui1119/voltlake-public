{#-
  The newest date is at most `days` before the as_of_date var. An empty model
  fails too. `where` narrows it to rows that hold a value.
-#}
{% test recent_within(model, column_name, days, where=none) %}
select max({{ column_name }}) as newest_date
from {{ model }}
{% if where %}where {{ where }}{% endif %}
having
    max({{ column_name }}) is null
    or max({{ column_name }}) < date '{{ var("as_of_date") }}' - {{ days }}
{% endtest %}
