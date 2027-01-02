"""Stage 4 of the JEPX analysis: the week-ahead backtest."""

from __future__ import annotations

from datetime import date

import numpy as np
import polars as pl
import pytest
from _jepx_synthetic import prices

from analysis.jepx.forecast import (
    METHODS,
    PriceGrid,
    backtest,
    build_samples,
    error_table,
    is_special_day,
    price_grid,
)
from analysis.jepx.load import system_prices

FIRST_DAY = date(2022, 1, 1)


@pytest.fixture(scope="module")
def grid() -> PriceGrid:
    return price_grid(system_prices(prices(FIRST_DAY, date(2023, 5, 31))))


def test_grid_rejects_a_missing_day() -> None:
    system = system_prices(prices(FIRST_DAY, date(2022, 1, 3)))
    gap = system.filter(pl.col("delivery_date") != date(2022, 1, 2))

    with pytest.raises(ValueError, match="consecutive"):
        price_grid(gap)


def test_grid_rejects_a_short_day() -> None:
    system = system_prices(prices(FIRST_DAY, date(2022, 1, 3)))

    with pytest.raises(ValueError, match="48"):
        price_grid(system.head(system.height - 1))


def test_grid_rejects_a_slot_that_stands_in_for_another() -> None:
    """The day still has 48 rows, so counting them is not enough."""
    system = system_prices(prices(FIRST_DAY, date(2022, 1, 3)))
    tenth = (pl.col("delivery_date") == date(2022, 1, 2)) & (pl.col("time_code") == 10)
    doubled = system.with_columns(
        pl.when(tenth).then(9).otherwise(pl.col("time_code")).alias("time_code")
    )

    with pytest.raises(ValueError, match="48"):
        price_grid(doubled)


@pytest.mark.parametrize(
    ("day", "expected"),
    [
        (date(2025, 5, 5), True),
        (date(2025, 8, 14), True),
        (date(2025, 12, 30), True),
        (date(2025, 6, 4), False),
    ],
)
def test_special_days(day: date, expected: bool) -> None:
    assert is_special_day(day) is expected


def test_nothing_after_the_origin_reaches_the_features(grid: PriceGrid) -> None:
    origin = 100
    changed_prices = grid.prices.copy()
    changed_prices[origin + 1 :] = 999.0
    changed = PriceGrid(grid.days, changed_prices)

    before = build_samples(grid, origin, origin, origin + 7)
    after = build_samples(changed, origin, origin, origin + 7)

    np.testing.assert_array_equal(before.features, after.features)
    for name in ("naive", "avg4w", "persistence"):
        np.testing.assert_array_equal(getattr(before, name), getattr(after, name))
    assert not np.array_equal(before.actual, after.actual)


def test_baselines_use_the_same_weekday_and_the_origin_day(grid: PriceGrid) -> None:
    origin, horizon = 100, 3
    target = origin + horizon

    samples = build_samples(grid, origin, origin, target)

    rows = samples.horizon == horizon
    weeks = [grid.prices[target - 7 * k] for k in (1, 2, 3, 4)]
    np.testing.assert_allclose(samples.naive[rows], weeks[0])
    np.testing.assert_allclose(samples.avg4w[rows], np.mean(weeks, axis=0))
    np.testing.assert_allclose(samples.persistence[rows], grid.prices[origin])
    np.testing.assert_allclose(samples.actual[rows], grid.prices[target])


def test_build_samples_needs_five_weeks_of_history(grid: PriceGrid) -> None:
    with pytest.raises(ValueError, match="history"):
        build_samples(grid, 20, 20, 27)


def test_backtest_predicts_every_test_slot_at_every_horizon(grid: PriceGrid) -> None:
    predictions = backtest(
        grid,
        first_test_year=2023,
        train_start=date(2022, 4, 1),
        params={"max_iter": 5, "min_samples_leaf": 20},
    )

    test_days = (date(2023, 5, 31) - date(2023, 4, 1)).days + 1
    assert predictions.height == test_days * 7 * 48
    assert predictions["day"].min() == date(2023, 4, 1)
    assert predictions.filter(pl.col("model") < 0.01).is_empty()
    assert set(METHODS) <= set(predictions.columns)


def test_error_table_reports_mean_and_median_absolute_error() -> None:
    predictions = pl.DataFrame(
        {
            "h": [1, 1, 1],
            "actual": [10.0, 10.0, 10.0],
            **{name: [11.0, 12.0, 16.0] for name in METHODS},
        }
    )

    table = error_table(predictions, "h")

    assert table["mae_model"].item() == pytest.approx(3.0)
    assert table["med_model"].item() == pytest.approx(2.0)
