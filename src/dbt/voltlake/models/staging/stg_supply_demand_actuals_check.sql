-- Nobody reads the rows: the tests on them stop the build before
-- supply_demand_actuals_daily when a day holds another area's file.
with hours as (
    select
        area_name,
        target_date,
        hour_of_day,
        demand_mw as demand_mwh
    from {{ ref('stg_supply_demand_actuals_hourly') }}
),

{{ demand_against_occto('hours') }}
