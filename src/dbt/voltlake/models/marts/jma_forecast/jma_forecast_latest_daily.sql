-- The newest forecast held for each area and day. No single issuance fills every
-- column: the short-term one has no daily probability and, on the day itself, no
-- minimum temperature, and the weekly one has no text. So each column takes the
-- newest issuance that gives it. The short-term forecast wins over the weekly one
-- of the same issuance time.
with daily as (
    select
        area_name,
        forecast_date,
        source_kind,
        report_datetime,
        weather_code,
        weather_text,
        pop_pct,
        reliability,
        row_number() over (
            partition by area_name, forecast_date
            order by report_datetime asc, source_kind desc
        ) as report_rank
    from {{ source('silver', 'jma_forecast_daily') }}
),

weather as (
    select
        area_name,
        forecast_date,
        arg_max(weather_code, report_rank) as weather_code,
        arg_max(weather_text, report_rank) as weather_text,
        arg_max(pop_pct, report_rank) as weekly_pop_pct,
        arg_max(source_kind, report_rank) as source_kind,
        max(report_datetime) as report_datetime
    from daily
    group by area_name, forecast_date
),

temperatures_ranked as (
    select
        area_name,
        forecast_date,
        temp_min_c,
        temp_max_c,
        row_number() over (
            partition by area_name, forecast_date
            order by report_datetime asc, source_kind desc
        ) as report_rank
    from {{ source('silver', 'jma_forecast_temp') }}
),

temperatures as (
    select
        area_name,
        forecast_date,
        arg_max(temp_min_c, report_rank) as temp_min_c,
        arg_max(temp_max_c, report_rank) as temp_max_c
    from temperatures_ranked
    group by area_name, forecast_date
),

-- Six-hour periods: a period that has begun drops out of the next issuance, so
-- each keeps the last probability given for it.
periods as (
    select
        area_name,
        forecast_date,
        valid_from,
        arg_max(pop_pct, report_datetime) as pop_pct
    from {{ source('silver', 'jma_forecast_pop') }}
    group by area_name, forecast_date, valid_from
),

period_maxima as (
    select
        area_name,
        forecast_date,
        max(pop_pct) as pop_pct
    from periods
    group by area_name, forecast_date
)

select
    weather.forecast_date as target_date,
    weather.area_name,
    area_mapping.city_name,
    weather.weather_code,
    weather.weather_text,
    temperatures.temp_min_c,
    temperatures.temp_max_c,
    coalesce(period_maxima.pop_pct, weather.weekly_pop_pct) as pop_pct,
    weather.source_kind,
    weather.report_datetime
from weather
left join temperatures
    on
        weather.area_name = temperatures.area_name
        and weather.forecast_date = temperatures.forecast_date
left join period_maxima
    on
        weather.area_name = period_maxima.area_name
        and weather.forecast_date = period_maxima.forecast_date
left join {{ source('silver', 'jma_area_mapping') }} as area_mapping
    on weather.area_name = area_mapping.area_name
