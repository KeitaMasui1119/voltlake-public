"""gold.occto_unit_generation_daily and its sum per area and fuel."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import date
from typing import Any

import pytest

from .conftest import BuildGold, GoldBuild

UNITS = "occto_unit_generation_daily"
BY_FUEL = "occto_generation_by_fuel_daily"
DAY = date(2026, 12, 28)
GAS = "火力（ガス）"


def _unit(
    unit: str,
    kwh: Sequence[int | None],
    *,
    plant: str = "GB583",
    area: str = "東京",
    fuel: str | None = GAS,
    name: str = "富津火力発電所",
    day: date = DAY,
) -> list[dict[str, Any]]:
    return [
        {
            "power_plant_code": plant,
            "unit_name": unit,
            "target_date": day,
            "time_code": slot,
            "generation_kwh": value,
            "area": area,
            "power_plant_name": name,
            "power_generation_method_and_fuel_type": fuel,
        }
        for slot, value in enumerate(kwh, 1)
    ]


@pytest.fixture(scope="module")
def built(build_gold: BuildGold) -> GoldBuild:
    return build_gold(
        "occto_unit_generation",
        silver={
            "occto_unit_generation_actuals": [
                # Off for 8 slots, then 100 MWh a slot with one slot of 150.
                *_unit("1-1", [0] * 8 + [100_000] * 39 + [150_000]),
                *_unit("1-2", [0] * 48),
                # Two of the slots were never filled in.
                *_unit("3", [None, None] + [50_000] * 46, plant="K1", area="関西"),
                *_unit("4", [None] * 48, plant="K2", area="関西", fuel=None),
                *_unit("5", [1_000] * 48, plant="K3", area="関西", fuel="地熱"),
                # The same unit under its earlier name and fuel.
                *_unit(
                    "1-1",
                    [1_000] * 48,
                    name="旧富津",
                    fuel="火力（石油）",
                    day=date(2026, 12, 27),
                ),
            ]
        },
    )


def test_half_hour_kwh_become_a_day_of_mwh_and_a_highest_mw(built: GoldBuild) -> None:
    assert built.row(UNITS, unit_name="1-1", target_date=DAY) == {
        "target_date": DAY,
        "power_plant_code": "GB583",
        "unit_name": "1-1",
        "power_plant_name": "富津火力発電所",
        "area_name": "tokyo",
        "fuel_type": "thermal_gas",
        "generation_mwh": 39 * 100 + 150,
        "max_output_mw": 300,
        "operating_slot_count": 40,
        "slot_count": 48,
    }


def test_a_units_name_and_fuel_are_those_of_the_day(built: GoldBuild) -> None:
    earlier = built.row(UNITS, unit_name="1-1", target_date=date(2026, 12, 27))

    assert (earlier["power_plant_name"], earlier["fuel_type"]) == (
        "旧富津",
        "thermal_oil",
    )


def test_slots_without_a_value_are_not_zero_output(built: GoldBuild) -> None:
    partial = built.row(UNITS, unit_name="3")
    empty = built.row(UNITS, unit_name="4")

    assert (partial["generation_mwh"], partial["slot_count"]) == (2300, 46)
    assert (empty["generation_mwh"], empty["max_output_mw"]) == (None, None)
    assert (empty["operating_slot_count"], empty["slot_count"]) == (0, 0)


def test_a_blank_and_an_unlisted_fuel_are_told_apart(built: GoldBuild) -> None:
    assert built.row(UNITS, unit_name="4")["fuel_type"] == "unknown"
    assert built.row(UNITS, unit_name="5")["fuel_type"] == "unmapped"
    # The new label is reported, and the day is published all the same.
    assert any("accepted_values" in warning for warning in built.warnings)


def test_units_are_summed_per_area_and_fuel(built: GoldBuild) -> None:
    tokyo = built.row(BY_FUEL, area_name="tokyo", target_date=DAY)
    kansai = built.row(BY_FUEL, area_name="kansai", fuel_type="thermal_gas")

    assert tokyo["generation_mwh"] == 4050
    assert (tokyo["unit_count"], tokyo["operating_unit_count"]) == (2, 1)
    assert tokyo["missing_slot_count"] == 0
    assert (kansai["generation_mwh"], kansai["missing_slot_count"]) == (2300, 2)
