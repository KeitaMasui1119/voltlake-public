"""Stage 8: the five models that are averaged, and how their settings are chosen."""

from __future__ import annotations

import os
from dataclasses import replace
from datetime import date
from pathlib import Path

import numpy as np
import pytest
from _jepx_synthetic import prices

from analysis.jepx import models
from analysis.jepx.forecast import PRICE_FLOOR, PriceGrid, price_grid
from analysis.jepx.load import system_prices
from analysis.jepx.model_days import Rows, build_rows
from analysis.jepx.models import (
    MEMBERS,
    ExtraTrees,
    Lasso,
    LightGbm,
    Model,
    NeuralNet,
    SimilarDays,
    forecast_year,
    mean_absolute_error,
)
from analysis.jepx.weather_leads import LEAD_VARIABLES, LEADS

TRAIN_START = date(2022, 4, 1)
YEAR = 2023


def _lightgbm_loads() -> bool:
    """CI has to have it; a computer without libgomp may go without."""
    try:
        import importlib

        importlib.import_module("lightgbm")
    except ImportError, OSError:
        if os.environ.get("CI"):
            raise
        return False
    return True


needs_lightgbm = pytest.mark.skipif(
    not _lightgbm_loads(), reason="LightGBM or libgomp is not installed"
)
SMALL: dict[str, Model] = {
    "lasso": Lasso(penalties=(0.01, 0.001), windows=(None,)),
    "extra_trees": ExtraTrees(leaf_rows=(20,), column_shares=(1.0,), trees=5),
    "neural_net": NeuralNet(
        layers=((8,),), penalties=(1.0,), epochs=(3,), seeds=(0, 1)
    ),
    "similar_days": SimilarDays(neighbours=(10, 30), weather_weights=(1.0,)),
    "lightgbm": LightGbm(
        leaves=(7,), leaf_rows=(20,), column_shares=(1.0,), max_trees=20
    ),
}
SMALL_MODELS = [
    pytest.param(name, marks=needs_lightgbm if name == "lightgbm" else ())
    for name in SMALL
]


@pytest.fixture(autouse=True)
def one_thread(monkeypatch: pytest.MonkeyPatch) -> None:
    """The suite runs in parallel, and LightGBM's threads spin while they wait."""
    monkeypatch.setattr(models, "THREADS", 1)


@pytest.fixture(scope="module")
def grid() -> PriceGrid:
    return price_grid(system_prices(prices(date(2022, 1, 1), date(2023, 6, 30))))


@pytest.fixture(scope="module")
def weather(grid: PriceGrid) -> dict[int, np.ndarray]:
    rng = np.random.default_rng(0)
    shape = (len(grid.days), 48, len(LEAD_VARIABLES))
    return {lead: rng.normal(size=shape) for lead in LEADS}


@pytest.fixture(scope="module")
def rows(grid: PriceGrid, weather: dict[int, np.ndarray]) -> Rows:
    return build_rows(grid, weather, grid.days.index(TRAIN_START))


def _split(rows: Rows, grid: PriceGrid) -> tuple[Rows, Rows]:
    start = grid.days.index(date(YEAR, 4, 1))
    return rows.where(rows.target < start), rows.where(rows.target >= start)


def test_the_five_members_are_the_ones_the_design_names() -> None:
    assert tuple(MEMBERS) == (
        "lightgbm",
        "lasso",
        "extra_trees",
        "neural_net",
        "similar_days",
    )


@pytest.mark.parametrize("name", SMALL_MODELS)
def test_a_model_learns_a_pattern_the_base_does_not_have(
    rows: Rows, grid: PriceGrid, name: str
) -> None:
    """The synthetic price repeats every 11 days, which four weeks average away."""
    train, test = _split(rows, grid)
    model = SMALL[name]

    forecast = model.fit(train, model.settings()[0])(test)

    assert forecast.shape == test.actual.shape
    assert (forecast >= PRICE_FLOOR).all()
    assert np.abs(forecast - test.actual).mean() < 1.0


def _hourly_below_zero(rows: Rows) -> Rows:
    """Another market's shape: 24 hours, one day ahead, prices that go negative."""
    ahead = rows.where(rows.horizon == 1)
    return replace(
        ahead,
        base=ahead.base[:, ::2] - 30,
        actual=ahead.actual[:, ::2] - 30,
        slots=ahead.slots[:, ::2],
        floor=-np.inf,
    )


@pytest.mark.parametrize("name", SMALL_MODELS)
def test_a_model_reads_the_hours_horizons_and_floor_from_the_rows(
    rows: Rows, grid: PriceGrid, name: str
) -> None:
    train, test = _split(_hourly_below_zero(rows), grid)
    model = SMALL[name]

    forecast = model.fit(train, model.settings()[0])(test)

    assert forecast.shape == (len(test.target), 24)
    assert forecast.max() < 0
    assert np.abs(forecast - test.actual).mean() < 1.0


def test_lasso_has_no_forecast_for_a_horizon_it_never_learned(
    rows: Rows, grid: PriceGrid
) -> None:
    train, test = _split(rows, grid)
    model = SMALL["lasso"]

    forecast = model.fit(train.where(train.horizon == 1), model.settings()[0])(test)

    assert np.isnan(forecast[test.horizon != 1]).all()
    assert not np.isnan(forecast[test.horizon == 1]).any()


@pytest.mark.parametrize("name", SMALL_MODELS)
def test_a_forecast_does_not_change_with_what_came_later(
    grid: PriceGrid, weather: dict[int, np.ndarray], name: str
) -> None:
    start = grid.days.index(date(YEAR, 4, 1))
    origin = start + 30
    later = grid.prices.copy()
    later[origin + 1 :] *= 3
    unknown = {lead: values.copy() for lead, values in weather.items()}
    for lead, values in unknown.items():
        values[origin + lead :] += 9.0
    first = grid.days.index(TRAIN_START)
    model = SMALL[name]

    forecasts = []
    for prices_, weather_ in ((grid.prices, weather), (later, unknown)):
        rows = build_rows(PriceGrid(grid.days, prices_), weather_, first)
        train = rows.where(rows.target < start)
        asked = rows.where(rows.origin == origin)
        forecasts.append(model.fit(train, model.settings()[0])(asked))

    # Threads add the trees up in any order, which moves the last digit.
    np.testing.assert_allclose(forecasts[0], forecasts[1], rtol=1e-12)


@pytest.mark.parametrize("name", SMALL_MODELS)
def test_the_setting_is_chosen_without_the_year_it_is_judged_on(
    grid: PriceGrid, weather: dict[int, np.ndarray], name: str
) -> None:
    start, end = grid.days.index(date(2023, 4, 1)), len(grid.days) - 1
    practice = grid.days.index(date(2023, 1, 1))
    first = grid.days.index(TRAIN_START)
    changed = grid.prices.copy()
    changed[start:] *= 5

    chosen = [
        forecast_year(
            SMALL[name],
            build_rows(PriceGrid(grid.days, values), weather, first),
            practice,
            start,
            end,
        ).setting
        for values in (grid.prices, changed)
    ]

    assert chosen[0] == chosen[1]


def test_the_best_setting_wins(rows: Rows, grid: PriceGrid) -> None:
    train, test = _split(rows, grid)
    model = SimilarDays(neighbours=(1, 300), weather_weights=(1.0,))

    scores = model.practise(train, test)

    errors = [
        mean_absolute_error(model.fit(train, setting)(test), test)
        for setting in model.settings()
    ]
    assert [error for _, error in scores] == pytest.approx(errors)


def test_lasso_scores_every_penalty_as_if_fitted_alone(
    rows: Rows, grid: PriceGrid
) -> None:
    train, test = _split(rows, grid)
    model = Lasso(penalties=(0.03, 0.003), windows=(None, 200))

    scores = model.practise(train, test)

    assert len(scores) == 4
    for setting, error in scores:
        alone = mean_absolute_error(model.fit(train, setting)(test), test)
        assert error == pytest.approx(alone, rel=1e-3)


def test_similar_days_are_taken_from_the_same_horizon(
    rows: Rows, grid: PriceGrid
) -> None:
    train, test = _split(rows, grid)
    model = SimilarDays(neighbours=(1,), weather_weights=(1.0,))
    # Mark each horizon by its own change: every neighbour must carry the mark.
    marked = replace(
        train, actual=train.base + train.level[:, None] * train.horizon[:, None]
    )

    forecast = model.fit(marked, model.settings()[0])(test)

    change = (forecast - test.base) / test.level[:, None]
    expected = np.broadcast_to(test.horizon[:, None], change.shape)
    np.testing.assert_allclose(change, expected)


@needs_lightgbm
def test_lightgbm_keeps_the_number_of_trees_the_practice_year_liked(
    rows: Rows, grid: PriceGrid
) -> None:
    train, test = _split(rows, grid)

    ((setting, _),) = SMALL["lightgbm"].practise(train, test)

    assert 1 <= setting["trees"] <= 20


def test_no_lightgbm_model_is_read_from_a_file_or_text() -> None:
    """GHSA-fhjh-xqqj-cjf5 needs a crafted model file, so none is ever loaded."""
    source = Path(__file__).resolve().parents[2] / "src"
    forbidden = ("model_file=", "model_str=", "model_from_string", "pred_contrib")

    found = [
        f"{path}: {word}"
        for path in source.rglob("*.py")
        for word in forbidden
        if word in path.read_text()
    ]

    assert found == []
