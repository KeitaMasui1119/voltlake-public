-- The peak forecast and supply blocks of every company's daily report, in MW.
--
-- Some companies rewrite the next-day block on the day it is for, with that day's
-- own forecast (all of Hokkaido's reports, half of Hokuriku's). It is kept only
-- when it was last updated on the report's own day. The update date has no year
-- ("4月2日", "04月01日", "12/13"), so the month and the day are compared.
{% set areas = [
    'hokkaido', 'tokyo', 'chubu', 'hokuriku', 'kansai', 'chugoku', 'okinawa'
] %}

{% for area in areas %}
    select
        '{{ area }}' as area_name,
        target_date,
        {{ mw_from_10k_kw('today_forecasted_peak_demand') }}
            as forecast_peak_demand_mw,
        case
            when
                cast(
                    regexp_extract_all(
                        next_day_forecasted_peak_updated_date, '[0-9]+'
                    ) as integer[]
                ) = [month(target_date), day(target_date)]
                then {{ mw_from_10k_kw('next_day_forecasted_peak_demand') }}
        end as next_day_forecast_peak_demand_mw,
        {{ mw_from_10k_kw('today_peak_supply_capacity') }} as peak_supply_capacity_mw
    from {{ source('silver', 'power_usage_' ~ area ~ '_daily_summary') }}
    {% if not loop.last %}union all by name{% endif %}
{% endfor %}
