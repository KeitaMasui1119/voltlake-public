"""The check of every reported demand against OCCTO's, before a mart is built.

A company's file that holds another area's demand must stop the build, also when
the two areas use about as much electricity: the day's total alone does not tell
Hokuriku from Shikoku (docs/design/gold-dbt.md).
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import date
from typing import Any

import pytest

from .conftest import BuildGold

DAY = date(2026, 12, 28)

# Two areas of about the same size, in MW: within 2% of each other over the day,
# apart by 5% in most hours.
MORNING_AREA = [3200] * 12 + [2900] * 12
EVENING_AREA = [3000] * 12 + [3040] * 12


def _occto(area: str, demand_mwh: Sequence[float]) -> list[dict[str, Any]]:
    return [
        {
            "target_date": DAY,
            "hour_of_day": hour,
            "area": area,
            "demand_mwh": float(value),
        }
        for hour, value in enumerate(demand_mwh)
    ]


def _power_usage(area: str, demand_mw: Sequence[int]) -> dict[str, list[Any]]:
    return {
        f"power_usage_{area}_hourly": [
            {"target_date": DAY, "hour_of_day": hour, "actual_demand": value // 10}
            for hour, value in enumerate(demand_mw)
        ],
        f"power_usage_{area}_daily_summary": [{"target_date": DAY}],
    }


def _area_supply_demand(area: str, demand_mw: Sequence[int]) -> dict[str, list[Any]]:
    # Two half hours around each hour's average.
    return {
        f"area_supply_demand_{area}": [
            {
                "target_date": DAY,
                "slot_of_day": hour * 2 + half,
                "demand_mw": value + (100 if half else -100),
            }
            for hour, value in enumerate(demand_mw)
            for half in (0, 1)
        ]
    }


def _supply_demand_actuals(area: str, demand_mw: Sequence[int]) -> dict[str, list[Any]]:
    return {
        f"supply_demand_actuals_{area}": [
            {
                "target_date": DAY,
                "hour_of_day": hour,
                "actual_demand_10k_kw": value // 10,
            }
            for hour, value in enumerate(demand_mw)
        ]
    }


REPORTS = {
    "power_usage": (_power_usage, "hokuriku", "shikoku"),
    "area_supply_demand": (_area_supply_demand, "hokuriku", "shikoku"),
    "supply_demand_actuals": (_supply_demand_actuals, "tohoku", "kyushu"),
}


@pytest.mark.parametrize("dataset", REPORTS)
def test_the_demand_of_an_area_of_the_same_size_stops_the_build(
    build_gold: BuildGold, dataset: str
) -> None:
    # Arrange: the other area's demand, to the MW, under this area's name.
    report, area, other_area = REPORTS[dataset]
    silver = {
        **report(area, EVENING_AREA),
        "occto_area_demand_actuals": [
            *_occto(area, MORNING_AREA),
            *_occto(other_area, EVENING_AREA),
        ],
    }

    # Act
    build = build_gold(dataset, silver=silver)

    # Assert: the check fails and the mart is not built.
    assert build.exit_code != 0
    assert [f for f in build.failures if "fits_another_area" in f]
    assert build.marts == {}


@pytest.mark.parametrize("dataset", REPORTS)
def test_the_areas_own_demand_is_published(build_gold: BuildGold, dataset: str) -> None:
    report, area, other_area = REPORTS[dataset]
    silver = {
        **report(area, MORNING_AREA),
        "occto_area_demand_actuals": [
            *_occto(area, MORNING_AREA),
            *_occto(other_area, EVENING_AREA),
        ],
    }

    build = build_gold(dataset, silver=silver)

    assert build.exit_code == 0, build.failures
    row = build.row(f"{dataset}_daily", area_name=area)
    assert row["demand_mwh"] == sum(MORNING_AREA)


def test_demand_like_no_areas_stops_the_build(build_gold: BuildGold) -> None:
    # Half of the area's own demand, and further still from the other area's.
    silver = {
        **_power_usage("hokuriku", [1500] * 24),
        "occto_area_demand_actuals": [
            *_occto("hokuriku", [3000] * 24),
            *_occto("chubu", [15000] * 24),
        ],
    }

    build = build_gold("power_usage", silver=silver)

    assert build.exit_code != 0
    failed = [f for f in build.failures if f.endswith(": fail")]
    assert len(failed) == 1
    assert "demand_gap_ratio" in failed[0]
    assert build.marts == {}


def test_a_provisional_value_near_another_area_does_not_stop_the_build(
    build_gold: BuildGold,
) -> None:
    # Tohoku's file was once 3% off OCCTO's while Kyushu was 3.6% away: the own
    # area still fits best, and a slightly better fit elsewhere proves nothing.
    reported = [3000] * 24
    silver = {
        **_power_usage("hokuriku", reported),
        "occto_area_demand_actuals": [
            *_occto("hokuriku", [3090] * 24),
            *_occto("shikoku", [2930] * 24),
        ],
    }

    build = build_gold("power_usage", silver=silver)

    assert build.exit_code == 0, build.failures


@pytest.mark.parametrize(
    "published",
    [
        pytest.param([("hokuriku", 10), ("shikoku", 24)], id="day-still-loading"),
        pytest.param([("shikoku", 24)], id="area-missing"),
    ],
)
def test_a_day_occto_has_not_finished_is_not_compared(
    build_gold: BuildGold, published: list[tuple[str, int]]
) -> None:
    silver = {
        **_power_usage("hokuriku", EVENING_AREA),
        "occto_area_demand_actuals": [
            row
            for area, hours in published
            for row in _occto(area, EVENING_AREA[:hours])
        ],
    }

    build = build_gold("power_usage", silver=silver)

    assert build.exit_code == 0, build.failures
