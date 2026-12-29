-- The hourly block of every company's daily report as one table, in MW. Hours
-- without an actual value (a report read during its day) are left out.
{% set areas = [
    'hokkaido', 'tokyo', 'chubu', 'hokuriku', 'kansai', 'chugoku', 'okinawa'
] %}

{% for area in areas %}
    select
        '{{ area }}' as area_name,
        target_date,
        hour_of_day,
        {{ mw_from_10k_kw('actual_demand') }} as demand_mw,
        usage_rate_pct
    from {{ source('silver', 'power_usage_' ~ area ~ '_hourly') }}
    where
        actual_demand is not null
        {{ keep_reported_by(area) }}
    {% if not loop.last %}union all by name{% endif %}
{% endfor %}
