-- Capacity out of service per day, area and fuel, from the outages power
-- producers must disclose (HJKS). A day, area and fuel without an outage has no
-- row.
select
    outage_days.target_date,
    outage_days.area_name,
    case
        when outage_days.fuel_type_ja is null then 'unknown'
        else coalesce(fuel_types.fuel_type, 'unmapped')
    end as fuel_type,
    cast(sum(outage_days.lost_mw) as double) as outage_mw,
    cast(sum(outage_days.full_day_lost_mw) as double) as full_day_outage_mw,
    cast(
        coalesce(
            sum(outage_days.lost_mw) filter (
                where outage_days.outage_category = '計画停止'
            ),
            0
        ) as double
    ) as planned_outage_mw,
    cast(
        coalesce(
            sum(outage_days.lost_mw) filter (
                where outage_days.outage_category = '計画外停止'
            ),
            0
        ) as double
    ) as unplanned_outage_mw,
    cast(
        coalesce(
            sum(outage_days.lost_mw) filter (
                where outage_days.outage_category = '出力低下'
            ),
            0
        ) as double
    ) as output_reduction_mw,
    cast(count(*) as integer) as unit_count
from {{ ref('stg_hjks_unit_outage_days') }} as outage_days
left join {{ ref('fuel_types') }} as fuel_types
    on outage_days.fuel_type_ja = fuel_types.fuel_type_ja
group by all
