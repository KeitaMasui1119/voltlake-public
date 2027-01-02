-- The hourly demand of the three companies' yearly CSVs as one table, in MW. Only
-- Shikoku publishes a supply capacity beside it.
{% set areas = ['tohoku', 'chugoku', 'shikoku'] %}

{% for area in areas %}
    select
        '{{ area }}' as area_name,
        target_date,
        hour_of_day,
        {{ mw_from_10k_kw('actual_demand_10k_kw') }} as demand_mw,
        {% if area == 'shikoku' %}
            {{ mw_from_10k_kw('supply_capacity_forecast_10k_kw') }}
                as supply_capacity_mw
        {% else %}
            cast(null as bigint) as supply_capacity_mw
        {% endif %}
    from {{ source('silver', 'supply_demand_actuals_' ~ area) }}
    where actual_demand_10k_kw is not null
    {% if not loop.last %}union all by name{% endif %}
{% endfor %}
