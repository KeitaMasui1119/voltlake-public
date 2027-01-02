"""Stage 8: the inputs every compared model reads."""

from __future__ import annotations

from datetime import date

import numpy as np
import pytest
from _jepx_synthetic import prices

from analysis.jepx.forecast import PriceGrid, build_samples, price_grid
from analysis.jepx.forecast_weather import model_inputs, recent_level
from analysis.jepx.load import system_prices
from analysis.jepx.model_days import (
    CALENDAR,
    PRICE,
    WEATHER,
    build_rows,
    day_inputs,
    fit_scaler,
    shuffled,
)
from analysis.jepx.weather_leads import LEAD_VARIABLES, LEADS

FIRST_ORIGIN = 100


@pytest.fixture(scope="module")
def grid() -> PriceGrid:
    return price_grid(system_prices(prices(date(2022, 1, 1), date(2022, 7, 31))))


@pytest.fixture(scope="module")
def weather(grid: PriceGrid) -> dict[int, np.ndarray]:
    rng = np.random.default_rng(0)
    shape = (len(grid.days), 48, len(LEAD_VARIABLES))
    return {lead: rng.normal(size=shape) for lead in LEADS}


def test_the_slot_inputs_are_the_stage_4b_inputs(
    grid: PriceGrid, weather: dict[int, np.ndarray]
) -> None:
    last = len(grid.days) - 1
    samples = build_samples(grid, FIRST_ORIGIN, last - 1, last)
    expected = model_inputs(samples, recent_level(grid.prices), weather)

    rows = build_rows(grid, weather, FIRST_ORIGIN)

    actual = rows.slots.reshape(-1, rows.slots.shape[-1])
    np.testing.assert_allclose(actual, expected, rtol=1e-5, atol=1e-5)
    np.testing.assert_array_equal(np.repeat(rows.horizon, 48), samples.horizon)
    np.testing.assert_allclose(rows.actual.ravel(), samples.actual)


def test_a_change_turns_back_into_the_price(
    grid: PriceGrid, weather: dict[int, np.ndarray]
) -> None:
    rows = build_rows(grid, weather, FIRST_ORIGIN)

    np.testing.assert_allclose(rows.to_yen(rows.change), rows.actual)


def test_nothing_after_the_origin_reaches_its_inputs(
    grid: PriceGrid, weather: dict[int, np.ndarray]
) -> None:
    origin = 150
    later = grid.prices.copy()
    later[origin + 1 :] += 50.0
    # For h days ahead the forecast issued h+1 days before is known, so what the
    # same leads say about days further ahead than that is not.
    unknown = {lead: values.copy() for lead, values in weather.items()}
    for lead, values in unknown.items():
        values[origin + lead :] += 50.0

    before = build_rows(grid, weather, FIRST_ORIGIN)
    after = build_rows(PriceGrid(grid.days, later), unknown, FIRST_ORIGIN)

    known = before.origin <= origin
    np.testing.assert_array_equal(before.slots[known], after.slots[known])
    np.testing.assert_array_equal(before.base[known], after.base[known])
    np.testing.assert_array_equal(before.level[known], after.level[known])
    for group in (PRICE, CALENDAR, WEATHER):
        np.testing.assert_array_equal(
            before.days[group][known], after.days[group][known]
        )


def test_seven_days_ahead_has_no_weather(
    grid: PriceGrid, weather: dict[int, np.ndarray]
) -> None:
    rows = build_rows(grid, weather, FIRST_ORIGIN)

    missing = np.isnan(rows.days[WEATHER]).all(axis=1)

    np.testing.assert_array_equal(missing, rows.horizon == 7)


def test_weather_is_scaled_by_the_days_that_have_it() -> None:
    values = np.full((400, 1), np.nan)
    values[360:, 0] = np.arange(40.0)

    scaled = fit_scaler(values).apply(values)

    # Filling first would shrink the spread and make real weather look extreme.
    assert scaled[360:, 0].std() == pytest.approx(1.0)
    assert (scaled[:360, 0] == 0).all()


def test_weather_outside_the_learned_range_is_held_at_its_edge() -> None:
    learned = np.arange(10.0)[:, None]
    scaler = fit_scaler(learned)

    assert scaler.apply(np.array([[500.0]])) == pytest.approx(
        scaler.apply(learned[-1:])
    )


@pytest.mark.parametrize("days_with_weather", [0, 29])
def test_weather_seen_on_too_few_days_is_ignored(days_with_weather: int) -> None:
    values = np.full((50, 1), np.nan)
    values[:days_with_weather, 0] = np.arange(days_with_weather)
    scaler = fit_scaler(values)

    assert scaler.apply(np.array([[30.0]])) == pytest.approx(0.0)


def test_the_day_inputs_are_finite_and_mark_missing_weather(
    grid: PriceGrid, weather: dict[int, np.ndarray]
) -> None:
    gappy = {lead: values.copy() for lead, values in weather.items()}
    for values in gappy.values():
        values[:140] = np.nan
    rows = build_rows(grid, gappy, FIRST_ORIGIN)

    inputs = day_inputs(rows)(rows)

    assert np.isfinite(inputs).all()
    has_weather = ~np.isnan(rows.days[WEATHER]).any(axis=1)
    assert len(np.unique(inputs[has_weather, -1])) == 1
    assert set(inputs[has_weather, -1]).isdisjoint(inputs[~has_weather, -1])


@pytest.mark.parametrize("group", [PRICE, CALENDAR, WEATHER])
def test_shuffling_a_group_moves_only_that_group(
    grid: PriceGrid, weather: dict[int, np.ndarray], group: str
) -> None:
    rows = build_rows(grid, weather, FIRST_ORIGIN)
    day_ahead = rows.where(rows.horizon == 1)

    moved = shuffled(day_ahead, group, np.random.default_rng(0))

    for name in (PRICE, CALENDAR, WEATHER):
        same = np.array_equal(moved.days[name], day_ahead.days[name])
        assert same == (name != group)
    np.testing.assert_array_equal(moved.actual, day_ahead.actual)
    # Slot and horizon, the first two columns, stay in place.
    np.testing.assert_array_equal(moved.slots[:, :, :2], day_ahead.slots[:, :, :2])
