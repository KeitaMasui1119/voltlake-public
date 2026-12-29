"""gold.occto_area_demand_daily: hourly MWh of an area rolled up to the day."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import date

import pytest

from .conftest import BuildGold, GoldBuild

DAY = date(2026, 12, 28)
SOURCE = "occto_area_demand_actuals"


def _hours(area: str, day: date, values: Sequence[float | None]) -> list[dict]:
    return [
        {"target_date": day, "hour_of_day": hour, "area": area, "demand_mwh": value}
        for hour, value in enumerate(values)
    ]


@pytest.fixture(scope="module")
def built(build_gold: BuildGold) -> GoldBuild:
    full_day = [100.0 + hour for hour in range(24)]
    return build_gold(
        "occto_area_demand",
        silver={
            SOURCE: [
                *_hours("tokyo", DAY, full_day),
                # 02:00 and 05:00 tie for the peak, 00:00 and 03:00 for the low.
                *_hours("kyushu", DAY, [10.0, 20.0, 50.0, 10.0, 20.0, 50.0, None]),
            ]
        },
    )


def test_a_day_is_one_row_with_its_energy_peak_and_minimum(built: GoldBuild) -> None:
    assert built.row("occto_area_demand_daily", area_name="tokyo") == {
        "target_date": DAY,
        "area_name": "tokyo",
        "demand_mwh": 24 * 100.0 + sum(range(24)),
        "peak_demand_mw": 123.0,
        "peak_hour": 23,
        "min_demand_mw": 100.0,
        "min_hour": 0,
        "hour_count": 24,
    }


def test_a_tie_takes_the_earliest_hour_and_an_empty_hour_is_not_counted(
    built: GoldBuild,
) -> None:
    row = built.row("occto_area_demand_daily", area_name="kyushu")

    assert (row["peak_hour"], row["min_hour"]) == (2, 0)
    assert row["hour_count"] == 6
    assert row["demand_mwh"] == 160.0


def test_an_unknown_area_or_stale_data_fails_the_build(build_gold: BuildGold) -> None:
    built = build_gold(
        "occto_area_demand",
        silver={SOURCE: _hours("atlantis", date(2026, 12, 1), [1.0] * 24)},
    )

    assert built.exit_code != 0
    assert any("accepted_values" in failure for failure in built.failures)
    assert any("recent_within" in failure for failure in built.failures)
