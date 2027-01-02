"""Stage 9: one market's two scored years, each learned from what precedes it."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import replace
from pathlib import Path

import numpy as np
import polars as pl
import pytest
from _epf_synthetic import market

from analysis.epf.backtest import (
    METHODS,
    MODELS,
    Details,
    read_run,
    run_market,
    write_run,
)
from analysis.epf.data import Market
from analysis.jepx import models
from analysis.jepx.models import MEMBERS, Lasso, Model, SimilarDays

YEAR = 70
DAYS = 6 * YEAR
SMALL: Mapping[str, Model] = {
    "lasso": Lasso(penalties=(0.01, 0.001), windows=(None,)),
    "similar_days": SimilarDays(neighbours=(5, 20), weather_weights=(1.0,)),
}


@pytest.fixture(autouse=True)
def one_thread(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(models, "THREADS", 1)


@pytest.fixture(scope="module")
def sample() -> Market:
    return market(DAYS, 2 * YEAR)


@pytest.fixture(scope="module")
def run(sample: Market) -> tuple[pl.DataFrame, Details]:
    return run_market(sample, SMALL, YEAR)


def test_the_models_are_stage_eights() -> None:
    assert tuple(MODELS) == tuple(MEMBERS)


def test_both_scored_years_hold_every_hour_and_method(
    sample: Market, run: tuple[pl.DataFrame, Details]
) -> None:
    frame, _ = run

    assert frame.height == 2 * YEAR * 24
    assert (
        frame["year"].value_counts().sort("year")["count"].to_list() == [YEAR * 24] * 2
    )
    assert frame["day"].min() == sample.days[-2 * YEAR]
    assert frame["day"].max() == sample.days[-1]
    assert set(METHODS) - set(frame.columns) == set(MEMBERS) - set(SMALL)
    assert frame.null_count().sum_horizontal().item() == 0
    assert not frame.select(pl.selectors.float().is_nan().any()).row(0).count(True)


def test_the_simple_methods(sample: Market, run: tuple[pl.DataFrame, Details]) -> None:
    frame, _ = run
    first = DAYS - 2 * YEAR

    for offset in range(7):
        day = first + offset
        rows = frame.filter(pl.col("day") == sample.days[day]).sort("hour")
        weekday = sample.days[day].weekday()
        back = 1 if weekday in (1, 2, 3, 4) else 7
        np.testing.assert_array_equal(rows["naive"], sample.prices[day - 7])
        np.testing.assert_array_equal(rows["persistence"], sample.prices[day - 1])
        np.testing.assert_array_equal(rows["weekday"], sample.prices[day - back])
        np.testing.assert_allclose(
            rows["avg7d"], sample.prices[day - 7 : day].mean(axis=0)
        )


def test_models_beat_the_simple_methods_when_the_driver_sets_the_price(
    run: tuple[pl.DataFrame, Details],
) -> None:
    frame, _ = run

    def error(name: str) -> float:
        return float(np.abs(frame[name] - frame["actual"]).mean())

    assert error("lasso") < 0.5 * error("naive")
    assert error("lasso_daily") < 0.5 * error("naive")


def test_weights_come_from_the_year_before(
    sample: Market, run: tuple[pl.DataFrame, Details]
) -> None:
    """Changing the last year's prices leaves both years' weights alone."""
    _, details = run
    prices = sample.prices.copy()
    prices[-YEAR:] += 15 * np.sin(np.arange(YEAR))[:, None]

    _, changed = run_market(replace(sample, prices=prices), SMALL, YEAR)

    assert len(details["weights"]) == 2
    for weights in details["weights"]:
        assert sum(weights.values()) == pytest.approx(1)
    assert changed["weights"] == details["weights"]
    assert changed["settings"] == details["settings"]


def test_a_later_price_changes_no_forecast(
    sample: Market, run: tuple[pl.DataFrame, Details]
) -> None:
    frame, _ = run
    day = DAYS - 20
    prices, drivers = sample.prices.copy(), sample.drivers.copy()
    prices[day:] += 50
    drivers[day + 1 :] += 50

    later, _ = run_market(replace(sample, prices=prices, drivers=drivers), SMALL, YEAR)

    through = pl.col("day") <= sample.days[day]
    names = [name for name in METHODS if name in frame.columns]
    names = [name for name in names if name not in ("lear", "dnn")]
    for name in names:
        np.testing.assert_allclose(
            frame.filter(through)[name], later.filter(through)[name], rtol=1e-9
        )


def test_a_market_too_short_for_the_practice_years_is_refused() -> None:
    with pytest.raises(ValueError, match="too short"):
        run_market(market(5 * YEAR, 2 * YEAR), SMALL, YEAR)


def test_a_run_is_saved_and_read(
    run: tuple[pl.DataFrame, Details], tmp_path: Path
) -> None:
    frame, details = run

    write_run(frame, details, tmp_path, "NP")
    saved, saved_details = read_run(tmp_path, "NP")

    assert saved.equals(frame)
    assert saved_details == details


def test_a_market_not_run_says_how_to_run_it(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError, match="backtest --markets NP"):
        read_run(tmp_path, "NP")
