-- 30-minute supply and demand rolled up to one row per day and area. A slot is
-- the half hour's average MW, so its energy is MW * 0.5 MWh.
--
-- The publisher's own total column is not used: it is 0 or off by thousands of
-- MW in a few Tokyo slots of January 2024. A source that a company leaves blank
-- for the whole day stays null, which is not the same as zero.
--
-- Built only after the demand agrees with OCCTO's:
-- depends_on: {{ ref('stg_area_supply_demand_check') }}
with slots as (
    select
        *,
        coalesce(hydro_mw, 0)
        + coalesce(geothermal_mw, 0)
        + coalesce(biomass_mw, 0)
        + coalesce(solar_mw, 0)
        + coalesce(wind_mw, 0) as renewable_mw,
        coalesce(thermal_lng_mw, 0)
        + coalesce(thermal_coal_mw, 0)
        + coalesce(thermal_oil_mw, 0)
        + coalesce(thermal_other_mw, 0) as thermal_mw
    from {{ ref('stg_area_supply_demand') }}
)

select
    target_date,
    area_name,
    {{ half_hour_mwh('demand_mw') }} as demand_mwh,
    cast(max(demand_mw) as double) as peak_demand_mw,
    {{ slot_of_max('demand_mw', 'slot_of_day') }} as peak_slot,
    cast(min(demand_mw) as double) as min_demand_mw,
    {{ slot_of_min('demand_mw', 'slot_of_day') }} as min_slot,
    {{ half_hour_mwh('nuclear_mw') }} as nuclear_mwh,
    {{ half_hour_mwh('thermal_mw') }} as thermal_mwh,
    {{ half_hour_mwh('thermal_lng_mw') }} as thermal_lng_mwh,
    {{ half_hour_mwh('thermal_coal_mw') }} as thermal_coal_mwh,
    {{ half_hour_mwh('thermal_oil_mw') }} as thermal_oil_mwh,
    {{ half_hour_mwh('thermal_other_mw') }} as thermal_other_mwh,
    {{ half_hour_mwh('hydro_mw') }} as hydro_mwh,
    {{ half_hour_mwh('geothermal_mw') }} as geothermal_mwh,
    {{ half_hour_mwh('biomass_mw') }} as biomass_mwh,
    {{ half_hour_mwh('solar_mw') }} as solar_mwh,
    {{ half_hour_mwh('wind_mw') }} as wind_mwh,
    {{ half_hour_mwh('renewable_mw') }} as renewable_mwh,
    cast(sum(renewable_mw) / nullif(sum(demand_mw), 0) as double)
        as renewable_to_demand_ratio,
    {{ half_hour_mwh(positive_part('pumped_storage_mw')) }}
        as pumped_storage_generation_mwh,
    {{ half_hour_mwh(negative_part('pumped_storage_mw')) }}
        as pumped_storage_pumping_mwh,
    {{ half_hour_mwh(positive_part('battery_mw')) }}
        as battery_discharge_mwh,
    {{ half_hour_mwh(negative_part('battery_mw')) }}
        as battery_charge_mwh,
    {{ half_hour_mwh(positive_part('interconnection_mw')) }}
        as interconnection_import_mwh,
    {{ half_hour_mwh(negative_part('interconnection_mw')) }}
        as interconnection_export_mwh,
    {{ half_hour_mwh('other_mw') }} as other_mwh,
    {{ half_hour_mwh('solar_curtailment_mw') }} as solar_curtailment_mwh,
    {{ half_hour_mwh('wind_curtailment_mw') }} as wind_curtailment_mwh,
    {{ half_hour_mwh('thermal_curtailment_mw') }} as thermal_curtailment_mwh,
    {{ half_hour_mwh('biomass_curtailment_mw') }} as biomass_curtailment_mwh,
    cast(count(*) as integer) as slot_count
from slots
group by target_date, area_name
