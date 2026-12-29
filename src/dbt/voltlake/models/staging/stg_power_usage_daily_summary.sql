-- The peak forecast and supply blocks of every company's daily report, in MW.
{% set areas = [
    'hokkaido', 'tokyo', 'chubu', 'hokuriku', 'kansai', 'chugoku', 'okinawa'
] %}

{% for area in areas %}
    select
        '{{ area }}' as area_name,
        target_date,
        {{ mw_from_10k_kw('today_forecasted_peak_demand') }}
            as forecast_peak_demand_mw,
        {{ mw_from_10k_kw('next_day_forecasted_peak_demand') }}
            as next_day_forecast_peak_demand_mw,
        {{ mw_from_10k_kw('today_peak_supply_capacity') }} as peak_supply_capacity_mw
    from {{ source('silver', 'power_usage_' ~ area ~ '_daily_summary') }}
    where
        true
        {{ keep_reported_by(area) }}
    {% if not loop.last %}union all by name{% endif %}
{% endfor %}
