"""gold.supply_demand_actuals_daily: hourly 万kW of three companies per day, in MW."""

from __future__ import annotations

from datetime import date
from typing import Any

import pytest

from .conftest import BuildGold, GoldBuild

MART = "supply_demand_actuals_daily"
DAY = date(2026, 12, 28)


def _hours(demand: list[int | None], **values: Any) -> list[dict[str, Any]]:
    return [
        {
            "target_date": DAY,
            "hour_of_day": hour,
            "actual_demand_10k_kw": value,
            **{name: column[hour] for name, column in values.items()},
        }
        for hour, value in enumerate(demand)
    ]


@pytest.fixture(scope="module")
def built(build_gold: BuildGold) -> GoldBuild:
    demand = [200] * 8 + [370] + [250] * 14 + [190]
    capacity = [300] * 8 + [420] + [500] * 15
    return build_gold(
        "supply_demand_actuals",
        silver={
            "supply_demand_actuals_shikoku": _hours(
                [*demand], supply_capacity_forecast_10k_kw=capacity
            ),
            "supply_demand_actuals_chugoku": _hours([600, 700, None]),
        },
    )


def test_a_day_of_shikoku_with_the_capacity_of_its_peak_hour(built: GoldBuild) -> None:
    assert built.row(MART, area_name="shikoku") == {
        "target_date": DAY,
        "area_name": "shikoku",
        "demand_mwh": (200 * 8 + 370 + 250 * 14 + 190) * 10,
        "peak_demand_mw": 3700,
        "peak_hour": 8,
        "min_demand_mw": 1900,
        "min_hour": 23,
        # Not the day's highest capacity, 5000.
        "supply_capacity_at_peak_mw": 4200,
        "hour_count": 24,
    }


def test_the_other_companies_have_no_capacity_and_empty_hours_are_left_out(
    built: GoldBuild,
) -> None:
    row = built.row(MART, area_name="chugoku")

    assert row["supply_capacity_at_peak_mw"] is None
    assert (row["demand_mwh"], row["hour_count"]) == (13_000, 2)
