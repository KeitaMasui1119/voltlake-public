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


def _summary(day: date, forecast: int, next_day: int | None) -> dict[str, Any]:
    return {
        "target_date": day,
        "today_forecasted_peak_demand": forecast,
        "next_day_forecasted_peak_demand": next_day,
        "today_peak_supply_capacity": 600,
    }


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
            # Okinawa's report under Hokuriku's name, then Hokuriku's own.
            "power_usage_hokuriku_hourly": [
                *_hours(date(2025, 12, 12), [90] * 24),
                *_hours(date(2025, 12, 13), [350] * 24),
            ],
            "power_usage_hokuriku_daily_summary": [
                _summary(date(2025, 12, 12), 95, next_day=96),
                _summary(date(2025, 12, 13), 360, next_day=None),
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


def test_a_day_with_hours_missing_has_no_forecast_error(built: GoldBuild) -> None:
    row = built.row(MART, area_name="chubu", target_date=DAY)

    assert row["hour_count"] == 14
    assert row["demand_mwh"] == 14_000
    assert row["forecast_peak_demand_mw"] == 1500
    assert row["peak_forecast_error_mw"] is None
    assert row["peak_forecast_error_ratio"] is None


def test_okinawas_report_under_hokurikus_name_is_left_out(built: GoldBuild) -> None:
    hokuriku = built.marts[MART].filter(area_name="hokuriku").to_dicts()

    assert [row["target_date"] for row in hokuriku] == [date(2025, 12, 13)]
    # Nor does its next-day forecast reach the first real day.
    assert hokuriku[0]["day_ahead_forecast_peak_demand_mw"] is None
