-- Nobody reads the rows: the tests on them stop the build before
-- power_usage_daily when a day holds another area's report, which a bulk load
-- once did for 2,082 days unnoticed (docs/design/gold-dbt.md).
with hours as (
    select
        area_name,
        target_date,
        hour_of_day,
        demand_mw as demand_mwh
    from {{ ref('stg_power_usage_hourly') }}
),

{{ demand_against_occto('hours') }}
