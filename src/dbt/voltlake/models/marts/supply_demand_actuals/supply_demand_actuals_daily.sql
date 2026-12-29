-- Hourly demand of the three companies' yearly CSVs rolled up to the day. Only
-- Shikoku publishes a supply capacity beside it.
{% set areas = ['tohoku', 'chugoku', 'shikoku'] %}

with hours as (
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
)

select
    target_date,
    area_name,
    cast(sum(demand_mw) as double) as demand_mwh,
    cast(max(demand_mw) as double) as peak_demand_mw,
    {{ slot_of_max('demand_mw', 'hour_of_day') }} as peak_hour,
    cast(min(demand_mw) as double) as min_demand_mw,
    {{ slot_of_min('demand_mw', 'hour_of_day') }} as min_hour,
    cast(
        first(supply_capacity_mw order by demand_mw desc, hour_of_day asc) as double
    ) as supply_capacity_at_peak_mw,
    cast(count(*) as integer) as hour_count
from hours
group by target_date, area_name
