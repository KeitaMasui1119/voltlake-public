-- Hourly demand of the three companies' yearly CSVs rolled up to the day.
--
-- Built only after the demand agrees with OCCTO's:
-- depends_on: {{ ref('stg_supply_demand_actuals_check') }}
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
from {{ ref('stg_supply_demand_actuals_hourly') }}
group by target_date, area_name
