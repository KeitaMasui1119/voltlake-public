"""Stage 8: Prophet, refitted every day, as a method to compare with."""

from __future__ import annotations

import importlib.util
import os
from datetime import date, timedelta

import numpy as np
import pytest

from analysis.jepx import models_prophet
from analysis.jepx.forecast import PriceGrid
from analysis.jepx.models_prophet import forecast_week, prophet_forecasts

needs_prophet = pytest.mark.skipif(
    importlib.util.find_spec("prophet") is None and not os.environ.get("CI"),
    reason="Prophet is not installed",
)
DAYS = 60


@pytest.fixture
def grid() -> PriceGrid:
    first = date(2024, 1, 1)
    days = tuple(first + timedelta(days=i) for i in range(DAYS))
    curve = 10 + 3 * np.sin(np.arange(48) / 48 * 2 * np.pi)
    return PriceGrid(days, np.tile(curve, (DAYS, 1)))


@needs_prophet
def test_prophet_follows_a_daily_pattern(grid: PriceGrid) -> None:
    week = forecast_week(grid.days[41], grid.prices[:42])

    assert week.shape == (7, 48)
    np.testing.assert_allclose(week, grid.prices[42:49], atol=0.3)


def test_each_target_gets_the_forecast_of_its_own_origin(
    grid: PriceGrid, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A stand-in that answers with the day it knows last and the day it means."""
    seen = {}

    def stand_in(last_day: date, prices: np.ndarray) -> np.ndarray:
        origin = grid.days.index(last_day)
        seen[origin] = prices
        answer = [np.full(48, 100 * origin + ahead) for ahead in range(1, 8)]
        return np.stack(answer)

    monkeypatch.setattr(models_prophet, "forecast_week", stand_in)
    monkeypatch.setattr(
        models_prophet, "_run", lambda tasks: [stand_in(*task) for task in tasks]
    )

    cube = prophet_forecasts(grid, 40, 50, train_days=30)

    assert cube.shape == (11, 7, 48)
    for target in range(40, 51):
        for horizon in range(1, 8):
            expected = 100 * (target - horizon) + horizon
            assert (cube[target - 40, horizon - 1] == expected).all()
    for origin, prices in seen.items():
        np.testing.assert_array_equal(prices, grid.prices[origin - 29 : origin + 1])


def test_prophet_refuses_to_start_without_enough_days(grid: PriceGrid) -> None:
    with pytest.raises(ValueError, match="needs 730 days"):
        prophet_forecasts(grid, 40, 50)
