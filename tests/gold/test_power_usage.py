"""gold.power_usage_daily: the でんき予報 reports (万kW) as one row per day, in MW."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import date, timedelta
from typing import Any

import pytest

from .conftest import BuildGold, GoldBuild

MART = "power_usage_daily"
DAY = date(2026, 12, 28)
DAY_BEFORE = DAY - timedelta(days=1)


def _hours(
    day: date, demand: Sequence[int | None], usage: Sequence[float] | None = None
) -> list[dict[str, Any]]:
    rates = usage or [80.0] * len(demand)
    return [
        {
            "target_date": day,
            "hour_of_day": hour,
            "actual_demand": value,
            "usage_rate_pct": rate,
        }
        for hour, (value, rate) in enumerate(zip(demand, rates, strict=True))
    ]


def _summary(
    day: date, forecast: int, next_day: int | None, *, updated: str | None = None
) -> dict[str, Any]:
    """One day's report, its next-day block last updated on that day or ``updated``."""
    if updated is None:
        updated = f"{day:%m/%d}"
    return {
        "target_date": day,
        "today_forecasted_peak_demand": forecast,
        "next_day_forecasted_peak_demand": next_day,
        "next_day_forecasted_peak_updated_date": updated,
        "today_peak_supply_capacity": 600,
    }


def _occto(day: date, area: str, demand_mwh: Sequence[int]) -> list[dict[str, Any]]:
    return [
        {
            "target_date": day,
            "hour_of_day": hour,
            "area": area,
            "demand_mwh": value,
        }
        for hour, value in enumerate(demand_mwh)
    ]


@pytest.fixture(scope="module")
def built(build_gold: BuildGold) -> GoldBuild:
    # 500 at 09:00 and 18:00, 300 at 00:00, 400 otherwise.
    demand = [300] + [400] * 8 + [500] + [400] * 8 + [500] + [400] * 5
    usage = [70.0] * 17 + [95.0, 90.0] + [70.0] * 5
    return build_gold(
        "power_usage",
        silver={
            "power_usage_tokyo_hourly": [
                *_hours(DAY_BEFORE, [400] * 24),
                *_hours(DAY, demand, usage),
            ],
            "power_usage_tokyo_daily_summary": [
                _summary(DAY_BEFORE, forecast=410, next_day=450),
                _summary(DAY, forecast=480, next_day=None),
            ],
            # Read during its day: the last ten hours have no actual value yet.
            "power_usage_chubu_hourly": _hours(DAY, [100] * 14 + [None] * 10),
            "power_usage_chubu_daily_summary": [_summary(DAY, 150, 160)],
            # OCCTO's own figures: 1% above Tokyo's report, nothing for the day
            # before, and a whole day for Chubu, whose report is not finished.
            "occto_area_demand_actuals": [
                *_occto(DAY, "tokyo", [4040] * 24),
                *_occto(DAY, "chubu", [9000] * 24),
            ],
        },
    )


def test_10_000_kw_become_mw_and_mwh(built: GoldBuild) -> None:
    row = built.row(MART, area_name="tokyo", target_date=DAY)

    assert row["demand_mwh"] == (300 + 400 * 21 + 500 * 2) * 10
    assert (row["peak_demand_mw"], row["peak_hour"]) == (5000, 9)
    assert (row["min_demand_mw"], row["min_hour"]) == (3000, 0)
    assert (row["max_usage_rate_pct"], row["max_usage_rate_hour"]) == (95.0, 17)
    assert row["peak_supply_capacity_mw"] == 6000
    assert row["hour_count"] == 24


def test_the_peak_is_compared_with_the_days_and_the_day_befores_forecast(
    built: GoldBuild,
) -> None:
    row = built.row(MART, area_name="tokyo", target_date=DAY)

    assert row["forecast_peak_demand_mw"] == 4800
    assert row["peak_forecast_error_mw"] == 200
    assert row["peak_forecast_error_ratio"] == pytest.approx(200 / 5000)
    # From the report of 12-27, not from the 28th's own next-day block.
    assert row["day_ahead_forecast_peak_demand_mw"] == 4500
    assert row["day_ahead_peak_forecast_error_mw"] == 500
    assert row["day_ahead_peak_forecast_error_ratio"] == pytest.approx(500 / 5000)


def test_the_first_day_held_has_no_day_ahead_forecast(built: GoldBuild) -> None:
    row = built.row(MART, area_name="tokyo", target_date=DAY_BEFORE)

    assert row["forecast_peak_demand_mw"] == 4100
    assert row["day_ahead_forecast_peak_demand_mw"] is None
    assert row["day_ahead_peak_forecast_error_mw"] is None


NEW_YEARS_EVE = date(2025, 12, 31)


@pytest.fixture(scope="module")
def updates(build_gold: BuildGold) -> GoldBuild:
    """Reports of 450 for the next day, each updated on another date."""
    # The day of the report, the company, and when its next-day block was updated.
    reports = [
        (DAY_BEFORE, "tokyo", "12/27"),
        (DAY_BEFORE, "chubu", "12月27日"),
        (DAY_BEFORE, "hokkaido", "12月28日"),
        (DAY_BEFORE, "kansai", "12/28"),
        (DAY_BEFORE, "chugoku", ""),
        (NEW_YEARS_EVE, "tokyo", "12/31"),
        (NEW_YEARS_EVE, "hokkaido", "1月1日"),
        (NEW_YEARS_EVE, "kansai", "1/1"),
        # One-digit months and days, with and without the zero.
        (date(2026, 4, 1), "chubu", "04月01日"),
        (date(2026, 4, 1), "hokuriku", "4月1日"),
        (date(2026, 4, 1), "hokkaido", "4月2日"),
    ]
    silver: dict[str, list[dict[str, Any]]] = {}
    for day, area, updated in reports:
        next_day = day + timedelta(days=1)
        silver.setdefault(f"power_usage_{area}_hourly", []).extend(
            [*_hours(day, [400] * 24), *_hours(next_day, [500] * 24)]
        )
        silver.setdefault(f"power_usage_{area}_daily_summary", []).extend(
            [
                _summary(day, 410, next_day=450, updated=updated),
                _summary(next_day, 480, next_day=None),
            ]
        )
    return build_gold("power_usage", silver=silver)


@pytest.mark.parametrize(
    ("area", "day"),
    [
        ("tokyo", DAY),
        ("chubu", DAY),
        ("tokyo", date(2026, 1, 1)),
        ("chubu", date(2026, 4, 2)),
        ("hokuriku", date(2026, 4, 2)),
    ],
)
def test_a_next_day_forecast_updated_on_its_own_day_is_the_day_ahead_forecast(
    updates: GoldBuild, area: str, day: date
) -> None:
    row = updates.row(MART, area_name=area, target_date=day)

    assert row["day_ahead_forecast_peak_demand_mw"] == 4500
    assert row["day_ahead_peak_forecast_error_mw"] == 500
    assert row["day_ahead_peak_forecast_error_ratio"] == pytest.approx(500 / 5000)


@pytest.mark.parametrize(
    ("area", "day"),
    [
        ("hokkaido", DAY),
        ("kansai", DAY),
        ("chugoku", DAY),
        ("hokkaido", date(2026, 1, 1)),
        ("kansai", date(2026, 1, 1)),
        ("hokkaido", date(2026, 4, 2)),
    ],
)
def test_a_next_day_forecast_rewritten_on_the_day_it_is_for_is_left_out(
    updates: GoldBuild, area: str, day: date
) -> None:
    """Some companies' files carry the day's own forecast in that block."""
    row = updates.row(MART, area_name=area, target_date=day)

    assert row["day_ahead_forecast_peak_demand_mw"] is None
    assert row["day_ahead_peak_forecast_error_mw"] is None
    assert row["day_ahead_peak_forecast_error_ratio"] is None
    # The rest of the day stays.
    assert row["peak_demand_mw"] == 5000
    assert row["forecast_peak_demand_mw"] == 4800
    assert row["peak_forecast_error_mw"] == 200


def test_a_day_with_hours_missing_has_no_forecast_error(built: GoldBuild) -> None:
    row = built.row(MART, area_name="chubu", target_date=DAY)

    assert row["hour_count"] == 14
    assert row["demand_mwh"] == 14_000
    assert row["forecast_peak_demand_mw"] == 1500
    assert row["peak_forecast_error_mw"] is None
    assert row["peak_forecast_error_ratio"] is None


def test_a_day_that_is_another_areas_report_stops_the_build(
    build_gold: BuildGold,
) -> None:
    # Arrange: Okinawa's demand under Hokuriku's name, on one of two days.
    demand = [350] * 24
    silver = {
        "power_usage_hokuriku_hourly": [
            *_hours(DAY_BEFORE, demand),
            *_hours(DAY, [90] * 24),
        ],
        "power_usage_hokuriku_daily_summary": [
            _summary(DAY_BEFORE, 360, next_day=None),
            _summary(DAY, 95, next_day=None),
        ],
        "occto_area_demand_actuals": [
            *_occto(DAY_BEFORE, "hokuriku", [3500] * 24),
            *_occto(DAY, "hokuriku", [3500] * 24),
            *_occto(DAY, "okinawa", [900] * 24),
        ],
    }

    # Act
    build = build_gold("power_usage", silver=silver)

    # Assert: the check fails and the mart is not built.
    assert build.exit_code != 0
    assert [f for f in build.failures if "demand_gap_ratio" in f]
    assert build.marts == {}
