-- One row per generating unit and day it is stopped or held down, from
-- 2016-04-01 (the disclosure rules in force since then; earlier outages are only
-- partly listed) to a year ahead: planned work is published in advance.
--
-- * Only what the newest list still holds. A row the publisher took back is not
--   an outage, and a row it kept next to a newer one of the same outage still is
--   (94% of the days only such a row covers had no output).
-- * recovery_date is a day the unit is back during: half of those days have
--   output, so it counts as part of the outage but not as a full day.
-- * No recovery date means out until further notice, so it runs to the last day,
--   or to the day the unit ends operation: a retired unit leaves the published
--   list, but its newest row stays in silver with that date.
-- * A unit silver has no row for was retired before the unit list was first
--   collected (2026-12-12). Its outage without a recovery date runs to the last
--   day OCCTO's generation reports hold the unit. They start on 2024-03-25: a
--   unit gone before then is left out, since nothing here says when it ended.
-- * Placeholder dates (2999, 9999) fall outside the days here.
{% set first_day = "date '2016-04-01'" %}
{% set last_day = "(date '" ~ var("as_of_date") ~ "' + 365)" %}
with listed_units as (
    select
        plant_code,
        plant_name,
        unit_name,
        operation_end_date
    from {{ source('silver', 'hjks_units') }}
    where is_latest_version
),

-- The units that are not listed under any plant name. By plant code and unit
-- name, since a plant's name changes over time in both sources.
last_reported as (
    select
        reports.power_plant_code as plant_code,
        reports.unit_name,
        max(reports.target_date) as last_reported_date
    from {{ source('silver', 'occto_unit_generation_actuals') }} as reports
    where
        not exists (
            select 1
            from listed_units
            where
                listed_units.plant_code = reports.power_plant_code
                and listed_units.unit_name = reports.unit_name
        )
    group by reports.power_plant_code, reports.unit_name
),

outages as (
    select
        outages.plant_code,
        outages.plant_name,
        outages.unit_name,
        outages.area_name,
        outages.plant_type,
        outages.outage_category,
        outages.outage_start at time zone 'Asia/Tokyo' as start_jst,
        cast(outages.outage_start at time zone 'Asia/Tokyo' as date)
            as start_date,
        -- Null while the publisher gives none.
        outages.recovery_date,
        coalesce(
            outages.recovery_date,
            listed_units.operation_end_date,
            last_reported.last_reported_date
        ) as last_date,
        case outages.outage_category
            when '出力低下' then outages.reduced_output_kw
            else outages.authorized_output_kw
        end / 1000.0 as lost_mw
    from {{ source('silver', 'hjks_outages') }} as outages
    left join listed_units
        on
            outages.plant_code = listed_units.plant_code
            and outages.plant_name = listed_units.plant_name
            and outages.unit_name = listed_units.unit_name
    left join last_reported
        on
            outages.plant_code = last_reported.plant_code
            and outages.unit_name = last_reported.unit_name
    where
        outages.is_in_latest_snapshot
        and (
            outages.recovery_date is not null
            or listed_units.plant_code is not null
            or last_reported.plant_code is not null
        )
),

outage_days as (
    select
        *,
        cast(
            unnest(
                generate_series(
                    greatest(start_date, {{ first_day }}),
                    least(coalesce(last_date, {{ last_day }}), {{ last_day }}),
                    interval 1 day
                )
            ) as date
        ) as target_date
    from outages
    where start_date <= {{ last_day }}
)

-- A unit is in several rows at once (a planned stop on top of a reduction, an
-- old row beside its replacement): it counts once, with its largest loss.
select
    target_date,
    plant_code,
    plant_name,
    unit_name,
    max(area_name) as area_name,
    max(plant_type) as fuel_type_ja,
    max(lost_mw) as lost_mw,
    coalesce(
        max(lost_mw) filter (
            where
            start_jst <= target_date
            and (recovery_date is null or target_date < recovery_date)
        ),
        0
    ) as full_day_lost_mw,
    -- The kind of the largest loss; an unplanned stop first among equals.
    first(
        outage_category
        order by
            lost_mw desc,
            outage_category = '計画外停止' desc,
            outage_category = '計画停止' desc
    ) as outage_category
from outage_days
group by target_date, plant_code, plant_name, unit_name
