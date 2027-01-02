"""Stage 9: what the models read about another market's day."""

from __future__ import annotations

from dataclasses import replace

import numpy as np
import pytest
from _epf_synthetic import market

from analysis.epf.rows import FIRST_TARGET, build_rows
from analysis.jepx.model_days import CALENDAR, PRICE, WEATHER


def test_one_row_per_day_one_day_ahead() -> None:
    sample = market()

    rows = build_rows(sample)

    assert rows.target.tolist() == list(range(FIRST_TARGET, len(sample.days)))
    assert (rows.target - rows.origin == 1).all()
    assert (rows.horizon == 1).all()
    np.testing.assert_array_equal(rows.actual, sample.prices[FIRST_TARGET:])
    day = rows.target[0]
    weeks = [sample.prices[day - 7 * week] for week in (1, 2, 3, 4)]
    np.testing.assert_allclose(rows.base[0], np.mean(weeks, axis=0))
    assert rows.level[0] == pytest.approx(sample.prices[day - 28 : day].mean())


def test_a_price_below_zero_is_a_forecast_like_any_other() -> None:
    rows = build_rows(market())

    assert rows.to_yen(np.full(rows.base.shape, -3.0)).min() < 0


def test_the_drivers_of_the_day_itself_are_known() -> None:
    sample = market()
    rows = build_rows(sample)
    day = rows.target[10]
    usual = np.mean([sample.drivers[day - 7 * week] for week in (1, 2, 3, 4)], axis=0)

    np.testing.assert_allclose(
        rows.slots[10, :, -4:],
        np.hstack([sample.drivers[day], sample.drivers[day] - usual]),
        rtol=1e-4,
    )
    three_hours = sample.drivers[day, 3:6].mean(axis=0)
    np.testing.assert_allclose(rows.days[WEATHER][10, 2:4], three_hours)


def test_holidays_are_the_countrys_own() -> None:
    sample = market()
    swedish, american = build_rows(sample), build_rows(replace(sample, country="US"))
    fourth_of_july = sample.days.index(sample.days[0].replace(month=7, day=4))
    row = fourth_of_july - FIRST_TARGET

    changed = swedish.days[CALENDAR][row] != american.days[CALENDAR][row]

    assert changed.sum() == 1


def test_nothing_after_the_day_before_reaches_a_row() -> None:
    """Except the drivers of the day itself, which are forecasts made before it."""
    sample = market()
    day = 200
    prices, drivers = sample.prices.copy(), sample.drivers.copy()
    prices[day:] += 100
    drivers[day + 1 :] += 100
    row = day - FIRST_TARGET

    before = build_rows(sample)
    after = build_rows(replace(sample, prices=prices, drivers=drivers))

    np.testing.assert_array_equal(before.slots[row], after.slots[row])
    np.testing.assert_array_equal(before.base[row], after.base[row])
    assert before.level[row] == after.level[row]
    for group in (PRICE, CALENDAR, WEATHER):
        np.testing.assert_array_equal(before.days[group][row], after.days[group][row])


def test_a_price_level_that_is_not_above_zero_is_refused() -> None:
    sample = market()

    with pytest.raises(ValueError, match="price level"):
        build_rows(replace(sample, prices=sample.prices - 60))
