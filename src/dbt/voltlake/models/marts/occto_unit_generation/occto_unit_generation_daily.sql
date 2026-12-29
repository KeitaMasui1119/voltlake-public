-- 30-minute output (kWh) of each generating unit rolled up to the day. A unit's
-- plant name, area and fuel are the day's own: a few change over the years. A
-- slot's kWh over half an hour is twice as many kW on average.
with days as (
    select
        target_date,
        power_plant_code,
        unit_name,
        max(power_plant_name) as power_plant_name,
        max(area) as area_ja,
        max(power_generation_method_and_fuel_type) as fuel_type_ja,
        cast(sum(generation_kwh) / 1000.0 as double) as generation_mwh,
        cast(max(generation_kwh) * 2 / 1000.0 as double) as max_output_mw,
        cast(count(*) filter (where generation_kwh > 0) as integer)
            as operating_slot_count,
        cast(count(generation_kwh) as integer) as slot_count
    from {{ source('silver', 'occto_unit_generation_actuals') }}
    group by target_date, power_plant_code, unit_name
)

select
    days.target_date,
    days.power_plant_code,
    days.unit_name,
    days.power_plant_name,
    area_names.area_name,
    -- `unknown`: the source leaves the label blank. `unmapped`: a label that is
    -- not in the seed yet.
    case
        when days.fuel_type_ja is null then 'unknown'
        else coalesce(fuel_types.fuel_type, 'unmapped')
    end as fuel_type,
    days.generation_mwh,
    days.max_output_mw,
    days.operating_slot_count,
    days.slot_count
from days
left join {{ ref('area_names') }} as area_names
    on days.area_ja = area_names.area_ja
left join {{ ref('occto_fuel_types') }} as fuel_types
    on days.fuel_type_ja = fuel_types.fuel_type_ja
