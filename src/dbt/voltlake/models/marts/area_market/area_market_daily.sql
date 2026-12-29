-- One row per JEPX area and day: the spot price next to the demand, renewable
-- output and capacity out of service of the same day and area.
--
-- The rows are the days with a price (nine areas, Okinawa has none), from the
-- first day OCCTO's area demand is held. A day's demand and output are null until
-- the day is complete: a half-loaded day would look like a day of low demand.
-- Kyushu's output is always null, as its supply-demand file is not collected.
with prices as (
    select
        delivery_date as target_date,
        area_name,
        avg_price,
        min_price,
        max_price,
        avg_system_price
    from {{ source('gold', 'jepx_spot_price_daily') }}
    where delivery_date >= date '2024-04-01'
),

demand as (
    select
        target_date,
        area_name,
        demand_mwh,
        peak_demand_mw
    from {{ ref('occto_area_demand_daily') }}
    where hour_count = 24
),

supply as (
    select
        target_date,
        area_name,
        solar_mwh,
        wind_mwh,
        renewable_mwh,
        renewable_to_demand_ratio,
        solar_curtailment_mwh,
        wind_curtailment_mwh
    from {{ ref('area_supply_demand_daily') }}
    where slot_count = 48
),

outages as (
    select
        target_date,
        area_name,
        sum(outage_mw) as outage_mw,
        sum(full_day_outage_mw) as full_day_outage_mw,
        sum(unplanned_outage_mw) as unplanned_outage_mw
    from {{ ref('hjks_outage_daily') }}
    group by target_date, area_name
)

select
    prices.target_date,
    prices.area_name,
    cast(prices.avg_price as double) as avg_price,
    cast(prices.min_price as double) as min_price,
    cast(prices.max_price as double) as max_price,
    cast(prices.avg_system_price as double) as avg_system_price,
    demand.demand_mwh,
    demand.peak_demand_mw,
    supply.solar_mwh,
    supply.wind_mwh,
    supply.renewable_mwh,
    supply.renewable_to_demand_ratio,
    supply.solar_curtailment_mwh,
    supply.wind_curtailment_mwh,
    -- No row means nothing was out: the outage list covers every area and day.
    cast(coalesce(outages.outage_mw, 0) as double) as outage_mw,
    cast(coalesce(outages.full_day_outage_mw, 0) as double) as full_day_outage_mw,
    cast(coalesce(outages.unplanned_outage_mw, 0) as double)
        as unplanned_outage_mw
from prices
left join demand
    on
        prices.target_date = demand.target_date
        and prices.area_name = demand.area_name
left join supply
    on
        prices.target_date = supply.target_date
        and prices.area_name = supply.area_name
left join outages
    on
        prices.target_date = outages.target_date
        and prices.area_name = outages.area_name
