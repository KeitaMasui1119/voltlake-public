-- How far each whole day of demand is from the same area's demand at OCCTO
-- (from 2024-04-01 on). Nobody reads the rows: the test on them stops the build
-- before power_usage_daily when a day holds another area's report, which a bulk
-- load once did for 2,082 days unnoticed (docs/design/gold-dbt.md).
with reported as (
    select
        area_name,
        target_date,
        sum(demand_mw) as demand_mwh
    from {{ ref('stg_power_usage_hourly') }}
    group by area_name, target_date
    having count(*) = 24
),

published as (
    select
        area as area_name,
        target_date,
        sum(demand_mwh) as demand_mwh
    from {{ source('silver', 'occto_area_demand_actuals') }}
    group by area, target_date
    having count(demand_mwh) = 24
)

select
    reported.area_name,
    reported.target_date,
    reported.demand_mwh,
    published.demand_mwh as occto_demand_mwh,
    reported.demand_mwh / nullif(published.demand_mwh, 0) - 1 as demand_gap_ratio
from reported
inner join published
    on
        reported.area_name = published.area_name
        and reported.target_date = published.target_date
