"""Stage 5 of the JEPX analysis (docs/design/jepx-outage-effect.md)."""

from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path

import polars as pl
import pytest

from analysis.jepx.outages import (
    EVENT_DAYS,
    add_outages,
    daily_outages,
    daily_panel,
    event_response,
    find_events,
    outage_correlations,
    quiet_days,
    score_outages,
    week_ago_changes,
)
from analysis.jepx.outages_report import CHARTS, run_outages

FIRST = date(2025, 1, 1)
WEATHER_NAMES = (
    "temperature_2m",
    "shortwave_radiation",
    "cloud_cover",
    "wind_speed_10m",
)


def _day(offset: int) -> date:
    return FIRST + timedelta(days=offset)


def _outages(rows: list[tuple[date, str, float, float]]) -> pl.DataFrame:
    """(day, area, outage, unplanned) rows, as one fuel."""
    return pl.DataFrame(
        rows,
        schema={
            "target_date": pl.Date,
            "area_name": pl.String,
            "outage_mw": pl.Float64,
            "unplanned_outage_mw": pl.Float64,
        },
        orient="row",
    ).with_columns(pl.lit("coal").alias("fuel_type"))


def _prices(days: int, areas: tuple[str, ...] = ("tokyo",)) -> pl.DataFrame:
    """Flat 48-slot prices: the day's number as the price."""
    return pl.DataFrame(
        [
            {
                "delivery_date": _day(offset),
                "time_code": code,
                "area_name": area,
                "area_price": float(offset),
            }
            for area in areas
            for offset in range(days)
            for code in range(1, 49)
        ]
    )


def test_daily_outages_add_the_fuels_and_read_a_missing_day_as_zero() -> None:
    """The gold table has no row for an area and day without an outage."""
    # Arrange
    rows = pl.concat(
        [
            _outages([(_day(0), "tokyo", 700.0, 100.0)]),
            _outages([(_day(0), "tokyo", 300.0, 300.0)]).with_columns(
                pl.lit("lng").alias("fuel_type")
            ),
            _outages([(_day(2), "tokyo", 50.0, 0.0)]),
        ]
    )

    # Act
    daily = daily_outages(rows, FIRST, _day(2), ("tokyo", "kansai"))

    # Assert
    tokyo = daily.filter(pl.col("area_name") == "tokyo").sort("day")
    assert tokyo["outage_mw"].to_list() == [1_000.0, 0.0, 50.0]
    assert tokyo["unplanned_outage_mw"].to_list() == [400.0, 0.0, 0.0]
    kansai = daily.filter(pl.col("area_name") == "kansai")
    assert kansai["outage_mw"].to_list() == [0.0, 0.0, 0.0]


def test_add_outages_joins_the_area_and_the_nationwide_total() -> None:
    daily = daily_outages(
        _outages([(_day(0), "tokyo", 700.0, 0.0), (_day(0), "kansai", 200.0, 0.0)]),
        FIRST,
        FIRST,
        ("tokyo", "kansai"),
    )
    rows = pl.DataFrame({"area_name": ["tokyo"], "day": [FIRST], "slot": [0]})

    joined = add_outages(rows, daily)

    assert joined["area_outage_mw"].to_list() == [700.0]
    assert joined["all_outage_mw"].to_list() == [900.0]


def test_correlations_separate_the_season_from_the_days_within_a_month() -> None:
    """Price and outage rise together inside each month, but the dear month is
    the one with the small outages, so the raw correlation is negative."""
    # Arrange
    january = [(date(2025, 1, d), 100.0 + d, 10.0 + d) for d in range(1, 11)]
    april = [(date(2025, 4, d), 1.0 + d, 500.0 + d) for d in range(1, 11)]
    panel = pl.DataFrame(
        january + april, schema=["day", "price", "outage_mw"], orient="row"
    ).with_columns(
        pl.lit("tokyo").alias("area_name"),
        pl.col("outage_mw").alias("unplanned_outage_mw"),
    )

    # Act
    row = outage_correlations(panel).row(0, named=True)

    # Assert
    assert row["outage_raw"] < -0.9
    assert row["outage_within_month"] == pytest.approx(1.0)


def test_events_are_rises_of_the_unplanned_outage_from_the_day_before() -> None:
    # Arrange
    levels = [0.0, 499.0, 999.0, 999.0, 200.0]
    daily = daily_outages(
        _outages([(_day(i), "tokyo", mw, mw) for i, mw in enumerate(levels)]),
        FIRST,
        _day(4),
        ("tokyo",),
    )

    # Act
    events = find_events(daily, 500.0)

    # Assert
    assert events.select("day", "rise_mw").rows() == [(_day(2), 500.0)]


def test_quiet_days_keep_a_week_clear_on_both_sides_of_an_event() -> None:
    daily = daily_outages(
        _outages([(_day(20), "tokyo", 900.0, 900.0)]), FIRST, _day(40), ("tokyo",)
    )
    events = pl.DataFrame({"area_name": ["tokyo"], "day": [_day(20)]})

    quiet = quiet_days(daily, events)["day"].to_list()

    assert _day(12) in quiet
    assert _day(28) in quiet
    assert not {_day(i) for i in range(13, 28)} & set(quiet)


def test_change_is_from_the_same_weekday_of_the_week_before() -> None:
    panel = daily_panel(_prices(10), daily_outages(_outages([]), FIRST, _day(9)))

    changes = week_ago_changes(panel).filter(pl.col("area_name") == "tokyo")

    assert changes["day"].to_list() == [_day(7), _day(8), _day(9)]
    assert changes["change"].to_list() == [7.0, 7.0, 7.0]


def test_event_response_is_the_change_over_that_of_the_quiet_days() -> None:
    """Changes are flat but for a 5 yen step from two days after the event."""
    # Arrange
    event = 40
    changes = pl.DataFrame(
        [
            {
                "area_name": "tokyo",
                "day": _day(i),
                "change": 1.0 + (5.0 if event + 2 <= i <= event + 6 else 0.0),
            }
            for i in range(80)
        ]
    )
    events = pl.DataFrame({"area_name": ["tokyo"], "day": [_day(event)]})
    quiet = pl.DataFrame(
        {"area_name": ["tokyo"] * 20, "day": [_day(i) for i in range(20)]}
    )

    # Act
    response = event_response(changes, events, quiet)

    # Assert
    assert response["offset"].to_list() == list(EVENT_DAYS)
    by_offset = dict(response.select("offset", "effect").rows())
    assert [by_offset[k] for k in (-1, 0, 1)] == pytest.approx([0.0, 0.0, 0.0])
    assert [by_offset[k] for k in (2, 6)] == pytest.approx([5.0, 5.0])
    assert response["n"].to_list() == [1] * len(EVENT_DAYS)


def test_event_response_interval_covers_events_that_disagree() -> None:
    # Arrange: two events three weeks apart, one up 4 yen and one down 2.
    def change(i: int) -> float:
        if 27 <= i <= 36:
            return 4.0
        return -2.0 if i >= 47 else 0.0

    changes = pl.DataFrame(
        {
            "area_name": ["tokyo"] * 60,
            "day": [_day(i) for i in range(60)],
            "change": [change(i) for i in range(60)],
        }
    )
    events = pl.DataFrame({"area_name": ["tokyo"] * 2, "day": [_day(30), _day(50)]})
    quiet = pl.DataFrame(
        {"area_name": ["tokyo"] * 10, "day": [_day(i) for i in range(10)]}
    )

    # Act
    row = event_response(changes, events, quiet).filter(pl.col("offset") == 2)

    # Assert
    assert row["effect"].item() == pytest.approx(1.0)
    assert row["low"].item() == pytest.approx(-2.0)
    assert row["high"].item() == pytest.approx(4.0)


def test_event_response_interval_includes_the_spread_of_the_quiet_days() -> None:
    """Every event is alike, but the quiet weeks they are compared with are not."""
    # Arrange: from a Monday, ten quiet weeks at +3 or -3, then ten event weeks.
    monday = date(2025, 1, 6)
    days = [monday + timedelta(days=i) for i in range(140)]
    changes = pl.DataFrame(
        {
            "area_name": ["tokyo"] * 140,
            "day": days,
            "change": [
                (3.0 if i // 7 % 2 else -3.0) if i < 70 else 1.0 for i in range(140)
            ],
        }
    )
    events = pl.DataFrame({"area_name": ["tokyo"] * 9, "day": days[73:136:7]})
    quiet = pl.DataFrame({"area_name": ["tokyo"] * 70, "day": days[:70]})

    # Act
    row = event_response(changes, events, quiet).filter(pl.col("offset") == 0)

    # Assert
    assert row["effect"].item() == pytest.approx(1.0)
    assert row["low"].item() < 0.0
    assert row["high"].item() > 2.0


def _scored_rows(days: int) -> pl.DataFrame:
    """Rows whose price above the level follows the outage and nothing else."""
    return pl.DataFrame(
        [
            {
                "area_name": "tokyo",
                "day": _day(offset),
                "slot": slot,
                "vs_level": float(offset % 5),
                "area_outage_mw": 1_000.0 * (offset % 5),
                "all_outage_mw": 2_000.0 * (offset % 5),
                **{f"obs_{name}": 10.0 for name in WEATHER_NAMES},
            }
            for offset in range(days)
            for slot in range(48)
        ]
    )


def test_scoring_sees_an_outage_that_moves_the_price() -> None:
    scores = score_outages(_scored_rows(210), _day(140))

    assert scores["model"].to_list() == ["weather", "plus_area", "plus_all"]
    weather, area, everywhere = scores["mae"].to_list()
    assert area < weather / 2
    assert everywhere < weather / 2
    assert scores["low"].to_list()[1] > 0
    assert scores["gain"].to_list()[0] is None


def _flat_weather(areas: tuple[str, ...], days: int) -> pl.DataFrame:
    start = pl.lit(FIRST).cast(pl.Datetime)
    hours = pl.DataFrame({"hour": list(range(days * 24 + 1))}).select(
        (start + pl.duration(hours=pl.col("hour"))).alias("time"),
        *(pl.lit(1.0).alias(name) for name in WEATHER_NAMES),
    )
    return (
        hours.join(pl.DataFrame({"area_name": areas}), how="cross")
        .join(pl.DataFrame({"kind": ["obs", "fc"]}), how="cross")
        .select("area_name", "kind", "time", *WEATHER_NAMES)
    )


def test_run_writes_two_charts_and_reads_nothing_after_until(tmp_path: Path) -> None:
    """A wild price and outage after ``until`` must leave every table unchanged."""
    # Arrange
    areas = ("tokyo", "kansai")
    days, until = 130, _day(110)
    prices = _prices(days, areas)
    levels = [(i, 900.0 if i % 40 >= 30 else 100.0) for i in range(days)]
    outages = _outages([(_day(i), area, mw, mw) for area in areas for i, mw in levels])
    weather = _flat_weather(areas, days)
    wild_prices = prices.with_columns(
        pl.when(pl.col("delivery_date") > until)
        .then(9_999.0)
        .otherwise(pl.col("area_price"))
        .alias("area_price")
    )
    wild_outages = outages.with_columns(
        pl.when(pl.col("target_date") > until)
        .then(99_999.0)
        .otherwise(pl.col(name))
        .alias(name)
        for name in ("outage_mw", "unplanned_outage_mw")
    )

    # Act
    def run(price_rows: pl.DataFrame, outage_rows: pl.DataFrame) -> str:
        return run_outages(
            price_rows,
            outage_rows,
            weather,
            tmp_path,
            first=FIRST,
            until=until,
            split=_day(80),
        )

    text = run(prices, outages)
    wild = run(wild_prices, wild_outages)

    # Assert
    assert text == wild
    assert all((tmp_path / name).stat().st_size > 10_000 for name in CHARTS)
