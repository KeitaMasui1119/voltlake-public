"""gold.jma_forecast_latest_daily: each column from the newest issuance giving it."""

from __future__ import annotations

from datetime import date, datetime
from typing import Any
from zoneinfo import ZoneInfo

import pytest

from .conftest import BuildGold, GoldBuild

MART = "jma_forecast_latest_daily"
JST = ZoneInfo("Asia/Tokyo")
TODAY = date(2026, 12, 29)
TOMORROW = date(2026, 12, 30)
NEXT_WEEK = date(2027, 1, 4)


def _at(day: int, hour: int) -> datetime:
    return datetime(2026, 12, day, hour, tzinfo=JST)


def _daily(
    target: date, kind: str, issued: datetime, code: str, **values: Any
) -> dict[str, Any]:
    return {
        "area_name": "tokyo",
        "forecast_date": target,
        "source_kind": kind,
        "report_datetime": issued,
        "weather_code": code,
        **values,
    }


def _temp(
    target: date, kind: str, issued: datetime, low: float | None, high: float
) -> dict[str, Any]:
    return {
        "area_name": "tokyo",
        "forecast_date": target,
        "source_kind": kind,
        "report_datetime": issued,
        "temp_min_c": low,
        "temp_max_c": high,
    }


def _pop(target: date, hour: int, issued: datetime, pct: int) -> dict[str, Any]:
    return {
        "area_name": "tokyo",
        "forecast_date": target,
        "valid_from": datetime(target.year, target.month, target.day, hour, tzinfo=JST),
        "report_datetime": issued,
        "pop_pct": pct,
    }


@pytest.fixture(scope="module")
def built(build_gold: BuildGold) -> GoldBuild:
    return build_gold(
        "jma_forecast",
        silver={
            "jma_forecast_daily": [
                _daily(TODAY, "weekly", _at(27, 17), "200", pop_pct=40),
                _daily(TODAY, "short", _at(28, 17), "101", weather_text="晴れ"),
                _daily(TODAY, "short", _at(29, 5), "111", weather_text="晴れ夜くもり"),
                # Both forecasts of 17:00 on the 28th cover the 30th.
                _daily(TOMORROW, "weekly", _at(28, 17), "202", pop_pct=50),
                _daily(TOMORROW, "short", _at(28, 17), "300", weather_text="雨"),
                _daily(NEXT_WEEK, "weekly", _at(28, 11), "101", pop_pct=20),
                _daily(NEXT_WEEK, "weekly", _at(28, 17), "201", pop_pct=30),
            ],
            "jma_forecast_temp": [
                _temp(TODAY, "weekly", _at(27, 17), 1.0, 9.0),
                _temp(TODAY, "short", _at(28, 17), 2.0, 12.0),
                # On the day itself the minimum is no longer given.
                _temp(TODAY, "short", _at(29, 5), None, 13.0),
                _temp(NEXT_WEEK, "weekly", _at(28, 17), 3.0, 11.0),
            ],
            "jma_forecast_pop": [
                # 00:00 is over by the 05:00 issuance; 06:00 is revised down.
                _pop(TODAY, 0, _at(28, 17), 30),
                _pop(TODAY, 6, _at(28, 17), 80),
                _pop(TODAY, 6, _at(29, 5), 10),
                _pop(TODAY, 12, _at(29, 5), 20),
            ],
            "jma_area_mapping": [{"area_name": "tokyo", "city_name": "東京"}],
        },
    )


def test_each_column_comes_from_the_newest_issuance_that_gives_it(
    built: GoldBuild,
) -> None:
    assert built.row(MART, target_date=TODAY) == {
        "target_date": TODAY,
        "area_name": "tokyo",
        "city_name": "東京",
        "weather_code": "111",
        "weather_text": "晴れ夜くもり",
        "temp_min_c": 2.0,
        "temp_max_c": 13.0,
        # 30 for the period that is over, not the 80 that was revised to 10.
        "pop_pct": 30,
        "source_kind": "short",
        "report_datetime": _at(29, 5),
    }


def test_the_short_term_forecast_wins_over_the_weekly_one_issued_with_it(
    built: GoldBuild,
) -> None:
    row = built.row(MART, target_date=TOMORROW)

    assert (row["weather_code"], row["source_kind"]) == ("300", "short")
    # The short-term forecast has no probability for the day, the weekly one has.
    assert row["pop_pct"] == 50


def test_a_day_only_the_weekly_forecast_covers(built: GoldBuild) -> None:
    row = built.row(MART, target_date=NEXT_WEEK)

    assert (row["weather_code"], row["pop_pct"]) == ("201", 30)
    assert (row["temp_min_c"], row["temp_max_c"]) == (3.0, 11.0)
    assert (row["weather_text"], row["source_kind"]) == (None, "weekly")
