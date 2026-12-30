"""gold.hjks_outage_daily: disclosed outages as capacity out of service per day."""

from __future__ import annotations

from datetime import date, datetime, time, timedelta
from typing import Any
from zoneinfo import ZoneInfo

import pytest

from .conftest import AS_OF, BuildGold, GoldBuild

MART = "hjks_outage_daily"
JST = ZoneInfo("Asia/Tokyo")
LAST_DAY = AS_OF + timedelta(days=365)
UPDATED = datetime.combine(AS_OF, time(1), tzinfo=JST)
# Unit 7 has ended since; the others have the placeholder, or nothing.
END_DATES = {"7号": date(2026, 9, 30), "4号": None}
LISTED = ("1号", "2号", "3号", "4号", "5号", "6号", "7号")


def _outage(
    unit: str,
    start: datetime,
    recovery: date | None,
    *,
    category: str = "計画停止",
    reduced: int | None = None,
    area: str = "tokyo",
    fuel: str | None = "火力（ガス）",
    row_hash: str = "a",
    listed_now: bool = True,
    updated: datetime = UPDATED,
) -> dict[str, Any]:
    return {
        "plant_code": "P1",
        "plant_name": "発電所",
        "unit_name": unit,
        "area_name": area,
        "plant_type": fuel,
        "authorized_output_kw": 1_000_000,
        "outage_category": category,
        "reduced_output_kw": reduced,
        "outage_start": start,
        "recovery_date": recovery,
        "row_hash": row_hash,
        "is_in_latest_snapshot": listed_now,
        "source_updated_at": updated,
    }


def _reported(unit: str, last_day: date) -> list[dict[str, Any]]:
    """The last two days of a unit in OCCTO's generation reports, idle."""
    return [
        {
            "target_date": day,
            "time_code": time_code,
            "power_plant_code": "P1",
            # OCCTO renames plants; the code and the unit name stay.
            "power_plant_name": "発電所（新名称）",
            "unit_name": unit,
            "generation_kwh": 0,
        }
        for day in (last_day - timedelta(days=1), last_day)
        for time_code in (1, 2)
    ]


def _jst(year: int, month: int, day: int, hour: int = 0) -> datetime:
    return datetime(year, month, day, hour, tzinfo=JST)


@pytest.fixture(scope="module")
def built(build_gold: BuildGold) -> GoldBuild:
    return build_gold(
        "hjks_outages",
        silver={
            "hjks_units": [
                {
                    "plant_code": "P1",
                    "plant_name": "発電所",
                    "unit_name": unit,
                    "is_latest_version": True,
                    "operation_end_date": END_DATES.get(unit, date(9999, 12, 31)),
                }
                for unit in LISTED
            ],
            "hjks_outages": [
                # 08:00 JST on the 10th is still the 9th in UTC.
                _outage("1号", _jst(2026, 6, 10, 8), date(2026, 6, 12)),
                # Held down by 300 MW from midnight, stopped on the 11th.
                _outage(
                    "2号",
                    _jst(2026, 6, 10),
                    date(2026, 6, 12),
                    category="出力低下",
                    reduced=300_000,
                ),
                _outage(
                    "2号",
                    _jst(2026, 6, 11, 9),
                    date(2026, 6, 11),
                    category="計画外停止",
                ),
                # The same outage listed twice, the older row ending later.
                _outage("3号", _jst(2026, 7, 1), date(2026, 7, 3)),
                _outage("3号", _jst(2026, 7, 1), date(2026, 7, 2), row_hash="b"),
                # Taken back by the publisher.
                _outage("3号", _jst(2026, 7, 20), date(2026, 7, 21), listed_now=False),
                # Out until further notice, and the same for a retired unit.
                _outage("4号", _jst(2015, 1, 1), None, area="kansai", fuel="原子力"),
                _outage("廃止", _jst(2015, 1, 1), None, area="kansai", fuel="原子力"),
                _outage("7号", _jst(2026, 9, 1), None, area="hokuriku"),
                # Retired before the unit list was collected, but OCCTO still
                # reported them for a while; the second stop is later than that.
                _outage("8号", _jst(2026, 3, 1), None, area="kyushu"),
                _outage("8号", _jst(2026, 4, 1), None, area="kyushu", row_hash="b"),
                # Listed under the plant's new name: still there, so not dated by
                # OCCTO, and left out as long as the names differ.
                _outage("2号", _jst(2026, 8, 1), None, area="tohoku")
                | {"plant_name": "発電所（旧名称）"},
                # Listed as well as reported: OCCTO's last day does not matter.
                _outage("4号", _jst(2026, 1, 1), None, area="kansai", fuel="原子力"),
                # Placeholder dates, and planned work past the last day.
                _outage("5号", _jst(2999, 12, 31), date(9999, 12, 31), area="chubu"),
                _outage(
                    "6号",
                    _jst(LAST_DAY.year, LAST_DAY.month, LAST_DAY.day),
                    LAST_DAY + timedelta(days=30),
                    area="shikoku",
                    fuel=None,
                ),
            ],
            "occto_unit_generation_actuals": [
                *_reported("8号", date(2026, 3, 30)),
                *_reported("4号", date(2026, 2, 1)),
                *_reported("2号", date(2026, 12, 28)),
            ],
        },
    )


def test_days_are_japanese_and_the_first_and_last_are_not_full(
    built: GoldBuild,
) -> None:
    rows = {
        row["target_date"].day: row
        for row in built.marts[MART].filter(area_name="tokyo").to_dicts()
        if row["target_date"].month == 6
    }

    assert sorted(rows) == [10, 11, 12]
    # Unit 1 stops at 08:00; unit 2 is held down by 300 MW from midnight.
    assert (rows[10]["outage_mw"], rows[10]["full_day_outage_mw"]) == (1300, 300)
    # Unit 2 now also stops, for part of the day.
    assert (rows[11]["outage_mw"], rows[11]["full_day_outage_mw"]) == (2000, 1300)
    # Both come back during the 12th.
    assert (rows[12]["outage_mw"], rows[12]["full_day_outage_mw"]) == (1300, 0)


def test_a_unit_counts_once_under_the_kind_of_its_largest_loss(
    built: GoldBuild,
) -> None:
    row = built.row(MART, area_name="tokyo", target_date=date(2026, 6, 11))

    assert row["unit_count"] == 2
    assert row["planned_outage_mw"] == 1000
    assert row["unplanned_outage_mw"] == 1000
    assert row["output_reduction_mw"] == 0


def test_an_outage_listed_twice_counts_once_and_one_taken_back_not_at_all(
    built: GoldBuild,
) -> None:
    july = {
        row["target_date"].day: row["outage_mw"]
        for row in built.marts[MART].filter(area_name="tokyo").to_dicts()
        if row["target_date"].month == 7
    }

    assert july == {1: 1000, 2: 1000, 3: 1000}


def test_no_recovery_date_runs_to_the_last_day_unless_the_unit_is_gone(
    built: GoldBuild,
) -> None:
    kansai = built.marts[MART].filter(area_name="kansai").sort("target_date")

    assert kansai["target_date"][0] == date(2016, 4, 1)
    assert kansai["target_date"][-1] == LAST_DAY
    assert kansai.height == (LAST_DAY - date(2016, 4, 1)).days + 1
    # One unit, not the retired one as well.
    assert set(kansai["outage_mw"]) == {1000.0}
    assert set(kansai["full_day_outage_mw"]) == {1000.0}
    assert set(kansai["fuel_type"]) == {"nuclear"}


def test_an_open_outage_ends_when_its_unit_ends_operation(built: GoldBuild) -> None:
    days = built.marts[MART].filter(area_name="hokuriku").sort("target_date")

    assert (days["target_date"][0], days["target_date"][-1]) == (
        date(2026, 9, 1),
        date(2026, 9, 30),
    )
    assert days["full_day_outage_mw"][-1] == 1000


def test_an_open_outage_of_an_unlisted_unit_ends_on_its_last_day_at_occto(
    built: GoldBuild,
) -> None:
    days = built.marts[MART].filter(area_name="kyushu").sort("target_date")

    assert days["target_date"].to_list() == [
        date(2026, 3, 1) + timedelta(days=offset) for offset in range(30)
    ]
    assert set(days["outage_mw"]) == {1000.0}
    assert set(days["full_day_outage_mw"]) == {1000.0}
    assert set(days["unit_count"]) == {1}


def test_a_unit_listed_under_another_plant_name_is_not_taken_for_a_retired_one(
    built: GoldBuild,
) -> None:
    assert built.marts[MART].filter(area_name="tohoku").is_empty()


def test_placeholder_dates_are_left_out_and_later_work_is_cut_at_a_year_ahead(
    built: GoldBuild,
) -> None:
    assert built.marts[MART].filter(area_name="chubu").is_empty()
    assert built.marts[MART].filter(area_name="shikoku")["target_date"].to_list() == [
        LAST_DAY
    ]
    assert built.row(MART, area_name="shikoku")["fuel_type"] == "unknown"


def test_a_feed_that_stopped_is_not_published(build_gold: BuildGold) -> None:
    stale = _outage("1号", _jst(2026, 12, 1), None, updated=_jst(2026, 12, 20))

    built = build_gold("hjks_outages", silver={"hjks_outages": [stale]})

    assert built.exit_code != 0
    assert any("source_updated_at" in failure for failure in built.failures)
