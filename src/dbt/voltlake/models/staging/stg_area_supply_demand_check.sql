-- Nobody reads the rows: the tests on them stop the build before
-- area_supply_demand_daily when a day holds another area's file.
with hours as (
    select
        area_name,
        target_date,
        slot_of_day // 2 as hour_of_day,
        sum(demand_mw) * 0.5 as demand_mwh
    from {{ ref('stg_area_supply_demand') }}
    group by area_name, target_date, hour_of_day
    having count(*) = 2
),

{{ demand_against_occto('hours') }}
