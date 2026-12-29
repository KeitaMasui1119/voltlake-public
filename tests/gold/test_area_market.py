"""gold.area_market_daily: price, demand, renewables and outages side by side."""

from __future__ import annotations

from datetime import date, datetime, time, timedelta
from typing import Any
from zoneinfo import ZoneInfo

import pytest

from .conftest import AS_OF, BuildGold, GoldBuild

MART = "area_market_daily"
JST = ZoneInfo("Asia/Tokyo")
DAY = AS_OF - timedelta(days=2)


def _price(day: date, area: str, price: float) -> dict[str, Any]:
    return {
        "delivery_date": day,
        "area_name": area,
        "avg_price": price,
        "min_price": price - 5,
        "max_price": price + 5,
        "avg_system_price": 11.0,
    }


def _demand(day: date, area: str, hours: int = 24) -> list[dict[str, Any]]:
    return [
        {
            "target_date": day,
            "hour_of_day": hour,
            "area": area,
            "demand_mwh": 1000.0 + hour,
        }
        for hour in range(hours)
    ]


def _supply(day: date, slots: int = 48) -> list[dict[str, Any]]:
    return [
        {
            "target_date": day,
            "slot_of_day": slot,
            "demand_mw": 1000.0,
            "solar_mw": 200.0,
            "wind_mw": 50.0,
        }
        for slot in range(slots)
    ]


@pytest.fixture(scope="module")
def built(build_gold: BuildGold) -> GoldBuild:
    outage = {
        "plant_code": "P1",
        "plant_name": "発電所",
        "area_name": "tokyo",
        "authorized_output_kw": 600_000,
        "outage_start": datetime.combine(DAY, time(9), tzinfo=JST),
        "recovery_date": DAY + timedelta(days=1),
        "row_hash": "a",
        "is_in_latest_snapshot": True,
        "source_updated_at": datetime.combine(DAY, time(9), tzinfo=JST),
    }
    return build_gold(
        "area_market",
        gold={
            "jepx_spot_price_daily": [
                _price(date(2024, 3, 31), "tokyo", 9.0),
                _price(DAY, "tokyo", 12.5),
                _price(DAY, "kyushu", 8.0),
                _price(DAY + timedelta(days=1), "tokyo", 13.0),
                # Tomorrow's price is out before anything else is known.
                _price(AS_OF + timedelta(days=1), "tokyo", 14.0),
            ]
        },
        silver={
            "occto_area_demand_actuals": [
                *_demand(DAY, "tokyo"),
                *_demand(DAY, "kyushu"),
                *_demand(DAY + timedelta(days=1), "tokyo", hours=10),
                *_demand(DAY, "okinawa"),
            ],
            "area_supply_demand_tokyo": [
                *_supply(DAY),
                *_supply(DAY + timedelta(days=1), slots=20),
            ],
            "hjks_outages": [
                {
                    **outage,
                    "unit_name": "1号",
                    "plant_type": "原子力",
                    "outage_category": "計画停止",
                },
                {
                    **outage,
                    "unit_name": "2号",
                    "plant_type": "水力",
                    "outage_category": "計画外停止",
                },
            ],
        },
    )


def test_the_same_day_and_area_side_by_side(built: GoldBuild) -> None:
    row = built.row(MART, area_name="tokyo", target_date=DAY)

    assert (row["avg_price"], row["min_price"], row["max_price"]) == (12.5, 7.5, 17.5)
    assert row["avg_system_price"] == 11.0
    assert row["demand_mwh"] == sum(1000 + hour for hour in range(24))
    assert row["peak_demand_mw"] == 1023
    assert (row["solar_mwh"], row["wind_mwh"]) == (200 * 24, 50 * 24)
    # Two units of different fuels are one figure for the area.
    assert (row["outage_mw"], row["unplanned_outage_mw"]) == (1200, 600)
    assert row["full_day_outage_mw"] == 0


def test_a_day_still_loading_has_a_price_but_no_demand_or_output(
    built: GoldBuild,
) -> None:
    partial = built.row(MART, area_name="tokyo", target_date=DAY + timedelta(days=1))
    tomorrow = built.row(MART, area_name="tokyo", target_date=AS_OF + timedelta(days=1))

    assert (partial["demand_mwh"], partial["solar_mwh"]) == (None, None)
    assert (tomorrow["avg_price"], tomorrow["demand_mwh"]) == (14.0, None)
    assert tomorrow["outage_mw"] == 0


def test_an_area_without_a_supply_file_keeps_its_row(built: GoldBuild) -> None:
    row = built.row(MART, area_name="kyushu", target_date=DAY)

    assert row["demand_mwh"] is not None
    assert (row["renewable_mwh"], row["outage_mw"]) == (None, 0)


def test_only_priced_areas_and_days_since_april_2024(built: GoldBuild) -> None:
    mart = built.marts[MART]

    assert set(mart["area_name"]) == {"tokyo", "kyushu"}
    assert mart["target_date"].min() == DAY
    assert mart.height == 4
