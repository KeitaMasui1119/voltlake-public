"""gold.area_supply_demand_daily: 30-minute MW rolled up to MWh per day and area."""

from __future__ import annotations

from datetime import date, timedelta
from typing import Any

import pytest

from .conftest import AS_OF, BuildGold, GoldBuild

MART = "area_supply_demand_daily"
DAY = date(2026, 12, 28)

# One slot of an area whose sources add up to its demand.
SLOT = {
    "demand_mw": 1000,
    "nuclear_mw": 100,
    "thermal_lng_mw": 200,
    "thermal_coal_mw": 150,
    "thermal_oil_mw": 10,
    "thermal_other_mw": 40,
    "hydro_mw": 80,
    "geothermal_mw": 20,
    "biomass_mw": 50,
    "solar_mw": 200,
    "wind_mw": 50,
    "pumped_storage_mw": 30,
    "battery_mw": 10,
    "interconnection_mw": 50,
    "other_mw": 10,
    "solar_curtailment_mw": 4,
    "wind_curtailment_mw": 2,
    # Off on purpose: the mart must not read the publisher's total.
    "total_mw": 0,
}


def _day(day: date, slots: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [
        {"target_date": day, "slot_of_day": slot, **SLOT, **values}
        for slot, values in enumerate(slots)
    ]


@pytest.fixture(scope="module")
def built(build_gold: BuildGold) -> GoldBuild:
    night = {"demand_mw": 800, "pumped_storage_mw": -300, "battery_mw": -20}
    export = {"demand_mw": 1200, "interconnection_mw": -150}
    blank: dict[str, Any] = dict.fromkeys(
        ("geothermal_mw", "other_mw", "battery_mw", "solar_curtailment_mw")
    )
    return build_gold(
        "area_supply_demand",
        silver={
            "area_supply_demand_tokyo": _day(DAY, [night] * 12 + [{}] * 24)
            + [
                {"target_date": DAY, "slot_of_day": slot, **SLOT, **export}
                for slot in range(36, 48)
            ]
            # A day published ahead: rows without values.
            + _day(DAY + timedelta(days=1), [dict.fromkeys(SLOT)] * 48),
            "area_supply_demand_shikoku": _day(DAY, [blank, {**blank, "wind_mw": 60}]),
            "area_supply_demand_tohoku": _day(AS_OF - timedelta(days=60), [{}] * 48),
        },
    )


def test_energy_is_half_an_hour_of_each_slots_average_power(built: GoldBuild) -> None:
    row = built.row(MART, area_name="tokyo")

    assert row["slot_count"] == 48
    assert row["demand_mwh"] == (12 * 800 + 24 * 1000 + 12 * 1200) / 2
    assert row["nuclear_mwh"] == 100 * 24
    assert row["thermal_mwh"] == (200 + 150 + 10 + 40) * 24
    assert row["solar_mwh"] == 200 * 24
    assert row["solar_curtailment_mwh"] == 4 * 24


def test_peak_and_minimum_name_their_first_slot(built: GoldBuild) -> None:
    row = built.row(MART, area_name="tokyo")

    assert (row["peak_demand_mw"], row["peak_slot"]) == (1200, 36)
    assert (row["min_demand_mw"], row["min_slot"]) == (800, 0)


def test_renewables_leave_pumped_storage_out(built: GoldBuild) -> None:
    row = built.row(MART, area_name="tokyo")

    assert row["renewable_mwh"] == (80 + 20 + 50 + 200 + 50) * 24
    assert row["renewable_to_demand_ratio"] == pytest.approx(9600 / 24000)


def test_signed_flows_are_split_into_two_positive_columns(built: GoldBuild) -> None:
    row = built.row(MART, area_name="tokyo")

    assert row["pumped_storage_generation_mwh"] == 30 * 36 / 2
    assert row["pumped_storage_pumping_mwh"] == 300 * 12 / 2
    assert row["battery_discharge_mwh"] == 10 * 36 / 2
    assert row["battery_charge_mwh"] == 20 * 12 / 2
    assert row["interconnection_import_mwh"] == 50 * 36 / 2
    assert row["interconnection_export_mwh"] == 150 * 12 / 2


def test_a_source_a_company_leaves_blank_is_null_not_zero(built: GoldBuild) -> None:
    row = built.row(MART, area_name="shikoku")

    blank = (
        "geothermal_mwh",
        "other_mwh",
        "battery_discharge_mwh",
        "battery_charge_mwh",
        "solar_curtailment_mwh",
        "thermal_curtailment_mwh",
    )
    assert {name: row[name] for name in blank} == dict.fromkeys(blank)
    # The renewable sum still counts what is there: 380 and 390 MW.
    assert row["renewable_mwh"] == 385
    assert row["slot_count"] == 2


def test_a_day_without_values_is_left_out(built: GoldBuild) -> None:
    days = built.marts[MART].filter(area_name="tokyo")["target_date"].to_list()

    assert days == [DAY]


def test_one_stale_area_warns_and_does_not_hold_back_the_others(
    built: GoldBuild,
) -> None:
    assert built.exit_code == 0
    assert any("every_group_recent" in warning for warning in built.warnings)
    assert built.row(MART, area_name="tohoku")["slot_count"] == 48
