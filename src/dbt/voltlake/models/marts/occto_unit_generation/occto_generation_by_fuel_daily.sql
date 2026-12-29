-- The units' daily output summed per area and fuel. Only the units OCCTO
-- publishes are in it, so it is not an area's whole generation.
select
    target_date,
    area_name,
    fuel_type,
    cast(sum(generation_mwh) as double) as generation_mwh,
    cast(count(*) as integer) as unit_count,
    cast(count(*) filter (where operating_slot_count > 0) as integer)
        as operating_unit_count,
    cast(sum(48 - slot_count) as integer) as missing_slot_count
from {{ ref('occto_unit_generation_daily') }}
group by target_date, area_name, fuel_type
