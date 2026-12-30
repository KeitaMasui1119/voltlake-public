-- The daily power usage reports (でんき予報) as one row per day and area: what the
-- demand was, what its peak was forecast to be, and how tight supply was.
--
-- Built only after the demand agrees with OCCTO's:
-- depends_on: {{ ref('stg_power_usage_demand_check') }}
with days as (
    select
        target_date,
        area_name,
        cast(sum(demand_mw) as double) as demand_mwh,
        cast(max(demand_mw) as double) as peak_demand_mw,
        {{ slot_of_max('demand_mw', 'hour_of_day') }} as peak_hour,
        cast(min(demand_mw) as double) as min_demand_mw,
        {{ slot_of_min('demand_mw', 'hour_of_day') }} as min_hour,
        cast(max(usage_rate_pct) as double) as max_usage_rate_pct,
        {{ slot_of_max('usage_rate_pct', 'hour_of_day') }} as max_usage_rate_hour,
        cast(count(*) as integer) as hour_count
    from {{ ref('stg_power_usage_hourly') }}
    group by target_date, area_name
),

forecasts as (
    select
        days.*,
        cast(today.forecast_peak_demand_mw as double) as forecast_peak_demand_mw,
        cast(day_before.next_day_forecast_peak_demand_mw as double)
            as day_ahead_forecast_peak_demand_mw,
        cast(today.peak_supply_capacity_mw as double) as peak_supply_capacity_mw,
        -- The peak of a day with hours missing may not be its peak.
        case when days.hour_count = 24 then days.peak_demand_mw end
            as full_day_peak_mw
    from days
    left join {{ ref('stg_power_usage_daily_summary') }} as today
        on
            days.area_name = today.area_name
            and days.target_date = today.target_date
    left join {{ ref('stg_power_usage_daily_summary') }} as day_before
        on
            days.area_name = day_before.area_name
            and days.target_date = day_before.target_date + 1
)

select
    target_date,
    area_name,
    demand_mwh,
    peak_demand_mw,
    peak_hour,
    min_demand_mw,
    min_hour,
    forecast_peak_demand_mw,
    full_day_peak_mw - forecast_peak_demand_mw as peak_forecast_error_mw,
    (full_day_peak_mw - forecast_peak_demand_mw) / nullif(full_day_peak_mw, 0)
        as peak_forecast_error_ratio,
    day_ahead_forecast_peak_demand_mw,
    full_day_peak_mw - day_ahead_forecast_peak_demand_mw
        as day_ahead_peak_forecast_error_mw,
    (full_day_peak_mw - day_ahead_forecast_peak_demand_mw)
    / nullif(full_day_peak_mw, 0) as day_ahead_peak_forecast_error_ratio,
    peak_supply_capacity_mw,
    max_usage_rate_pct,
    max_usage_rate_hour,
    hour_count
from forecasts
