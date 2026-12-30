"""Stage 7: what a battery would have earned on the spot price."""

from __future__ import annotations

import itertools
from collections.abc import Mapping
from datetime import date, timedelta
from pathlib import Path

import numpy as np
import polars as pl
import pytest
from _jepx_synthetic import prices

from analysis.jepx.__main__ import main
from analysis.jepx.battery import (
    CEILING,
    CHARGE,
    DISCHARGE,
    Battery,
    daily_earnings,
    earnings,
    past_earnings,
    schedule,
)
from analysis.jepx.battery_report import (
    RIVALS,
    areas_that_pass,
    best_rivals,
    break_even,
    run_battery,
    top_days,
)
from analysis.jepx.forecast import SLOTS
from analysis.jepx.forecast_areas import SERIES, write_series
from analysis.jepx.forecast_weather import CANDIDATE

TWO_HOURS = Battery(hours=2)
FREE = Battery(hours=1, efficiency=1.0, fee=0.0)
RNG_DAYS = 60


def _random_prices(seed: int, days: int = RNG_DAYS) -> np.ndarray:
    return np.random.default_rng(seed).uniform(0.01, 40, (days, SLOTS)).round(2)


def _scores(columns: Mapping[str, np.ndarray], first: date) -> pl.DataFrame:
    """One row per day and slot, as backtest-areas saves them."""
    days = len(next(iter(columns.values())))
    return pl.DataFrame(
        {
            "day": [first + timedelta(days=d) for d in range(days) for _ in range(48)],
            "slot": [slot for _ in range(days) for slot in range(1, 49)],
            **{name: grid.ravel() for name, grid in columns.items()},
        }
    )


def test_a_day_with_one_cheap_and_one_dear_block_earns_the_spread() -> None:
    # Arrange: 1,000 kWh bought at 10 yen, 850 kWh sold at 30, 0.03 yen on each.
    day = np.full((1, SLOTS), 20.0)
    day[0, 4:8], day[0, 34:38] = 10.0, 30.0

    # Act
    actions = schedule(day, TWO_HOURS)

    # Assert
    assert np.flatnonzero(actions[0] == CHARGE).tolist() == [4, 5, 6, 7]
    assert np.flatnonzero(actions[0] == DISCHARGE).tolist() == [34, 35, 36, 37]
    expected = 850 * (30 - 0.03) - 1000 * (10 + 0.03)
    assert earnings(day, actions, TWO_HOURS) == pytest.approx([expected])


def test_the_dear_block_before_the_cheap_one_cannot_be_used() -> None:
    day = np.full((1, SLOTS), 20.0)
    day[0, 4:8], day[0, 34:38] = 30.0, 10.0

    # 20 yen is the most there is after the cheap block
    assert earnings(day, schedule(day, TWO_HOURS), TWO_HOURS) == pytest.approx(
        [850 * (20 - 0.03) - 1000 * (10 + 0.03)]
    )


def test_a_spread_smaller_than_the_losses_is_left_alone() -> None:
    day = np.full((1, SLOTS), 20.0)
    day[0, 4:8] = 18.0

    assert not schedule(day, TWO_HOURS).any()


def test_the_schedule_is_the_best_of_every_possible_one() -> None:
    # Arrange: seven slots that differ, the rest worth nothing to either side.
    rng = np.random.default_rng(1)
    battery = Battery(hours=1, efficiency=0.85, fee=0.03)
    for _ in range(30):
        day = np.full((1, SLOTS), 50.0)
        day[0, 7:] = 0.0
        day[0, :7] = rng.uniform(0, 40, 7)
        # Act
        found = earnings(day, schedule(day, battery), battery)[0]
        # Assert: over the seven slots, by brute force
        best = 0.0
        for actions in itertools.product((-1, 0, 1), repeat=7):
            level = np.cumsum(actions)
            if level.min() < 0 or level[-1] != 0 or actions.count(CHARGE) > 2:
                continue
            whole = np.zeros((1, SLOTS), dtype=np.int8)
            whole[0, :7] = actions
            best = max(best, earnings(day, whole, battery)[0])
        assert found == pytest.approx(best)


@pytest.mark.parametrize("hours", [1, 2, 4])
def test_the_battery_is_never_overfilled_and_ends_the_day_empty(hours: int) -> None:
    actions = schedule(_random_prices(2), Battery(hours=hours))

    level = actions.cumsum(axis=1)
    assert level.min() >= 0
    assert level.max() <= 2 * hours
    assert (level[:, -1] == 0).all()
    # one cycle a day, however it is split up
    assert (actions == CHARGE).sum(axis=1).max() <= 2 * hours


def test_among_equal_prices_every_method_takes_the_same_slots() -> None:
    day = np.full((1, SLOTS), 20.0)
    day[0, 10:30], day[0, 34:44] = 0.01, 30.0

    first = schedule(day, TWO_HOURS)

    # The average of equal prices is off in its last digits, not in its order.
    noisy = day + np.random.default_rng(0).uniform(-1e-12, 1e-12, day.shape)
    assert (schedule(noisy, TWO_HOURS) == first).all()


def test_no_forecast_earns_more_than_the_ceiling_on_any_day() -> None:
    frame = _scores(
        {"actual": _random_prices(3), "guess": _random_prices(4)}, date(2025, 4, 1)
    )

    daily = daily_earnings(frame, ["guess"], TWO_HOURS)

    assert (daily["guess"] <= daily[CEILING] + 1e-6).all()
    assert (daily["guess"] < 0).any()


def test_the_real_prices_settle_a_plan_but_never_change_it() -> None:
    # Arrange
    guess, actual, other = (_random_prices(seed) for seed in (5, 6, 7))
    first = date(2025, 4, 1)

    # Act
    daily = daily_earnings(
        _scores({"actual": other, "guess": guess}, first), ["guess"], TWO_HOURS
    )

    # Assert: the plan made from the guess alone, at the other prices
    plan = schedule(guess, TWO_HOURS)
    assert daily["guess"].to_list() == pytest.approx(
        earnings(other, plan, TWO_HOURS).tolist()
    )
    assert daily["guess"].to_list() != pytest.approx(
        earnings(actual, plan, TWO_HOURS).tolist()
    )


def test_a_day_that_lacks_a_slot_is_left_out_for_every_method() -> None:
    first = date(2025, 4, 1)
    frame = _scores({"actual": _random_prices(8, 4), "a": _random_prices(9, 4)}, first)
    holed = frame.filter(
        ~((pl.col("day") == first) & (pl.col("slot") == 7))
    ).with_columns(
        pl.when((pl.col("day") == first + timedelta(days=2)) & (pl.col("slot") == 1))
        .then(None)
        .otherwise(pl.col("a"))
        .alias("a")
    )

    daily = daily_earnings(holed, ["a"], TWO_HOURS)

    assert daily["day"].to_list() == [
        first + timedelta(days=1),
        first + timedelta(days=3),
    ]


def test_past_earnings_need_the_day_before_too() -> None:
    # Arrange: 3 April is missing, as Hokkaido's days after the 2018 earthquake.
    first = date(2024, 4, 1)
    frame = prices(first, first + timedelta(days=5)).filter(
        pl.col("delivery_date") != first + timedelta(days=2)
    )

    # Act
    past = past_earnings(frame, first, TWO_HOURS)

    # Assert
    tokyo = past.filter(pl.col("series") == "tokyo")
    assert [day.day for day in tokyo["day"]] == [2, 5, 6]
    assert tokyo["fy"].unique().to_list() == [2024]
    assert past["series"].n_unique() == 9
    # Every day has the same shape here, so yesterday's hours are the best ones.
    assert tokyo["persistence"].to_list() == pytest.approx(tokyo[CEILING].to_list())


def test_an_area_passes_only_when_no_rival_earns_as_much_in_either_year() -> None:
    table = pl.DataFrame(
        {
            "series": ["tokyo", "tokyo", "kyushu", "kyushu", "chubu"],
            "fy": [2025, 2026, 2025, 2026, 2025],
            "a": [1.0, 1.0, 1.0, 3.0, 1.0],
            "b": [2.0, 2.0, 2.0, 2.0, 1.0],
            CANDIDATE: [2.1, 2.1, 2.1, 3.0, 9.0],
        }
    )

    assert areas_that_pass(table, ["a", "b"]) == ["tokyo"]


def test_the_lead_is_over_the_rival_that_earns_the_most() -> None:
    earned = dict.fromkeys(RIVALS, 100.0) | {"avg7d": 300.0, CANDIDATE: 350.0}
    daily = pl.DataFrame(
        {
            "series": "tokyo",
            "fy": 2025,
            "day": [date(2025, 4, 1) + timedelta(days=n) for n in range(28)],
            **{name: [value] * 28 for name, value in earned.items()},
        }
    )

    row = best_rivals(daily).row(0, named=True)

    assert row["rival"] == "avg7d"
    assert (row["lead"], row["low"], row["high"]) == pytest.approx((50, 50, 50))


def test_the_top_days_are_the_tenth_with_the_highest_ceiling() -> None:
    # Arrange: two of twenty days earn 100, the others 10; the forecast gets half
    # of the dear days and all of the others.
    ceiling = [100.0] * 2 + [10.0] * 18
    daily = pl.DataFrame(
        {
            "series": "tokyo",
            "fy": 2025,
            CEILING: ceiling,
            CANDIDATE: [50.0] * 2 + [10.0] * 18,
        }
    )

    row = top_days(daily, [CANDIDATE]).row(0, named=True)

    assert row["ceiling_share"] == pytest.approx(200 / 380)
    assert row[f"{CANDIDATE}_top"] == pytest.approx(0.5)
    assert row[f"{CANDIDATE}_other"] == pytest.approx(1.0)


def test_the_break_even_price_is_the_earnings_of_the_years_per_kwh() -> None:
    # 10,000 yen a day for 1,000 kWh is 10 yen per kWh a day.
    table = pl.DataFrame({"series": ["tokyo"], "fy": [2025], CEILING: [10_000.0]})

    row = break_even(table, [CEILING]).row(0, named=True)

    assert row[f"{CEILING}_15"] == pytest.approx(10 * 365 * 15)


@pytest.fixture(scope="module")
def saved(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Prices and forecasts of all ten series for ten weeks of both years."""
    folder = tmp_path_factory.mktemp("battery")
    prices(date(2024, 3, 25), date(2024, 5, 31)).write_parquet(
        folder / "prices.parquet"
    )
    for index, series in enumerate(SERIES):
        years = []
        for year in (2025, 2026):
            actual = _random_prices(100 * index + year, 35)
            noise = _random_prices(100 * index + year + 50, 35)
            columns = dict.fromkeys((*RIVALS, "scaled"), noise) | {CANDIDATE: actual}
            first = date(year, 11, 1)
            years.append(
                _scores({"actual": actual, **columns}, first)
                .drop("system_plus_gap")
                .with_columns(pl.lit(1).alias("h"), pl.lit(year).alias("fy"))
            )
        write_series(pl.concat(years), folder / "scores", series, date(2026, 12, 5))
    return folder


def _command(folder: Path, out: Path, until: str) -> list[str]:
    return [
        "battery",
        *("--data", str(folder / "prices.parquet")),
        *("--forecasts", str(folder / "scores")),
        *("--out", str(out)),
        *("--until", until),
    ]


def test_the_command_prints_the_verdict_and_draws_three_charts(
    saved: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    main(_command(saved, tmp_path, "2026-12-05"))

    text = capsys.readouterr().out
    # The forecast is the price itself here, so it earns the ceiling everywhere.
    assert "areas that pass: 9 of 9" in text
    assert sorted(path.name for path in tmp_path.glob("*.png")) == [
        "16_battery_ceiling.png",
        "17_battery_share.png",
        "18_battery_day.png",
    ]


def test_the_days_kept_for_the_final_judgement_are_refused(
    saved: Path, tmp_path: Path
) -> None:
    with pytest.raises(ValueError, match="score-reserved-days"):
        main(_command(saved, tmp_path, "2026-12-06"))


def test_the_other_batteries_are_reported_next_to_the_main_one(
    saved: Path, tmp_path: Path
) -> None:
    from analysis.jepx.forecast_areas import read_series

    frames = read_series(saved / "scores", SERIES, date(2026, 12, 5))
    text = run_battery(pl.read_parquet(saved / "prices.parquet"), frames, tmp_path)

    for label in ("4 h, 85%", "2 h, 75%", "2 h, 95%"):
        assert label in text
