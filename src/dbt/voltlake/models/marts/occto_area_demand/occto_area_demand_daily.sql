-- Hourly demand of the ten areas rolled up to one row per day and area. The
-- hourly MWh is numerically the hour's average MW, so peak and minimum are MW.
select
    target_date,
    area as area_name,
    cast(round(sum(demand_mwh), 3) as double) as demand_mwh,
    cast(max(demand_mwh) as double) as peak_demand_mw,
    cast(
        first(hour_of_day order by demand_mwh desc nulls last, hour_of_day asc)
        as integer
    ) as peak_hour,
    cast(min(demand_mwh) as double) as min_demand_mw,
    cast(
        first(hour_of_day order by demand_mwh asc nulls last, hour_of_day asc)
        as integer
    ) as min_hour,
    cast(count(demand_mwh) as integer) as hour_count
from {{ source('silver', 'occto_area_demand_actuals') }}
where demand_mwh is not null
group by target_date, area
