"""Run the stage 8 models on one market's last two years, as stage 8 does.

A year is 364 days. Each scored year is learned from everything before it, with
settings chosen on the year before. One more year is forecast ahead of the two,
only to learn the first weights from.
"""

from __future__ import annotations

import itertools
import json
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl
from sklearn.ensemble import HistGradientBoostingRegressor

from analysis.epf.data import DNN, HOURS, LEAR, YEAR, Market
from analysis.epf.rows import FIRST_TARGET, build_rows
from analysis.jepx.ensemble import fitted_weights, weighted
from analysis.jepx.forecast import MODEL_PARAMS
from analysis.jepx.forecast_weather import REFERENCE_WEEKS
from analysis.jepx.model_days import Rows
from analysis.jepx.models import (
    ExtraTrees,
    Lasso,
    LightGbm,
    Model,
    NeuralNet,
    Setting,
    SimilarDays,
    YearForecast,
    forecast_year,
)

SCORED_YEARS = 2
SIMPLE = ("naive", "avg4w", "avg7d", "persistence", "weekday")
CURRENT, LASSO, LASSO_DAILY = "current", "lasso", "lasso_daily"
MEAN, FITTED = "mean", "fitted"
# Stage 8's five. A market has about 1/14 of JEPX's rows, so some candidates were
# widened on the years before the scored ones; the design lists which.
MODELS: Mapping[str, Model] = {
    "lightgbm": LightGbm(leaf_rows=(50, 100, 500)),
    "lasso": Lasso(),
    "extra_trees": ExtraTrees(leaf_rows=(2, 5, 20)),
    "neural_net": NeuralNet(penalties=(10.0, 30.0, 100.0), epochs=(100, 300, 1000)),
    "similar_days": SimilarDays(weather_weights=(1.0, 3.0, 10.0)),
}
METHODS = (*SIMPLE, CURRENT, *MODELS, MEAN, FITTED, LASSO_DAILY, LEAR, DNN)
SATURDAY, MONDAY = 5, 0
Details = Mapping[str, Any]
Run = Mapping[str, YearForecast]


def _simple_forecasts(market: Market, target: np.ndarray) -> dict[str, np.ndarray]:
    prices = market.prices
    weekday = np.array([market.days[day].weekday() for day in target])
    weekly = (weekday >= SATURDAY) | (weekday == MONDAY)
    return {
        "naive": prices[target - 7],
        "avg4w": np.mean([prices[target - 7 * week] for week in REFERENCE_WEEKS], 0),
        "avg7d": np.mean([prices[target - back] for back in range(1, 8)], axis=0),
        "persistence": prices[target - 1],
        # The benchmark's own: a week back on Saturday, Sunday and Monday.
        "weekday": prices[np.where(weekly, target - 7, target - 1)],
    }


def _current_model(train: Rows, asked: Rows) -> np.ndarray:
    """Stage 4b's model with the settings it has always had."""
    width = train.slots.shape[2]
    model = HistGradientBoostingRegressor(**MODEL_PARAMS)
    change = (train.actual - train.base) / train.level[:, None]
    model.fit(
        train.slots.reshape(-1, width),
        change.ravel(),
        sample_weight=np.repeat(train.level, HOURS),
    )
    learned = model.predict(asked.slots.reshape(-1, width)).reshape(asked.base.shape)
    return asked.base + asked.level[:, None] * learned


def _relearned_daily(
    model: Model, rows: Rows, setting: Setting, target: np.ndarray
) -> np.ndarray:
    """The year's setting, learned again every day from all days before it."""
    return np.concatenate(
        [
            model.fit(rows.where(rows.target < day), setting)(
                rows.where(rows.target == day)
            )
            for day in target
        ]
    )


def _year_starts(market: Market, year_days: int) -> list[int]:
    """The first day of the year for the weights, then of each scored year."""
    years = SCORED_YEARS + 1
    first = len(market.days) - years * year_days
    practice = first - year_days
    if practice - FIRST_TARGET < year_days:
        raise ValueError(f"{market.name} is too short for the practice years")
    return [first + year_days * n for n in range(years)]


def _learned_weights(run: Run) -> np.ndarray:
    """Shaped (models, 1): stage 8 has a column per days ahead."""
    forecasts, actual = _stacked(run), _asked(run).actual
    return fitted_weights(forecasts[:, :, None], actual[:, None])


def _stacked(run: Run) -> np.ndarray:
    """(models, days, hours)"""
    return np.stack([year.forecast for year in run.values()])


def _asked(run: Run) -> Rows:
    """The year's rows, which are the same for every model."""
    return next(iter(run.values())).rows


def _year_forecasts(
    market: Market, rows: Rows, lasso: Model, run: Run, weights: np.ndarray
) -> dict[str, np.ndarray]:
    """Every method's forecasts for one scored year, each (days, hours)."""
    asked = _asked(run)
    target = asked.target
    forecasts = _stacked(run)
    setting = run[LASSO].setting
    return {
        **_simple_forecasts(market, target),
        CURRENT: _current_model(rows.where(rows.target < target[0]), asked),
        **{name: year.forecast for name, year in run.items()},
        MEAN: forecasts.mean(axis=0),
        FITTED: weighted(forecasts[:, :, None], weights)[:, 0],
        LASSO_DAILY: _relearned_daily(lasso, rows, setting, target),
        **{
            name: values[target - len(market.days)]
            for name, values in market.published.items()
        },
    }


def _long(
    market: Market, year: int, asked: Rows, forecasts: Mapping[str, np.ndarray]
) -> pl.DataFrame:
    target = asked.target
    return pl.DataFrame(
        {
            "year": np.full(len(target) * HOURS, year),
            "day": [market.days[day] for day in np.repeat(target, HOURS)],
            "hour": np.tile(np.arange(HOURS), len(target)),
            "actual": asked.actual.ravel(),
            **{name: values.ravel() for name, values in forecasts.items()},
        }
    )


def run_market(
    market: Market, models: Mapping[str, Model] = MODELS, year_days: int = YEAR
) -> tuple[pl.DataFrame, Details]:
    """Every method's forecasts for the scored years, and what was chosen."""
    starts = _year_starts(market, year_days)
    rows = build_rows(market)
    runs: list[Run] = [
        {
            name: forecast_year(
                model, rows, start - year_days, start, start + year_days - 1
            )
            for name, model in models.items()
        }
        for start in starts
    ]
    frames, weights = [], []
    for year, (before, run) in enumerate(itertools.pairwise(runs), start=1):
        learned = _learned_weights(before)
        forecasts = _year_forecasts(market, rows, models[LASSO], run, learned)
        frames.append(_long(market, year, _asked(run), forecasts))
        weights.append(dict(zip(run, learned[:, 0].tolist(), strict=True)))
    details = {
        "settings": [
            {name: dict(year.setting) for name, year in run.items()} for run in runs[1:]
        ],
        "weights": weights,
    }
    return pl.concat(frames), details


def write_run(frame: pl.DataFrame, details: Details, folder: Path, name: str) -> Path:
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"{name}.parquet"
    frame.write_parquet(path)
    path.with_suffix(".json").write_text(json.dumps(details, indent=1))
    return path


def read_run(folder: Path, name: str) -> tuple[pl.DataFrame, Details]:
    path = folder / f"{name}.parquet"
    if not path.exists():
        raise FileNotFoundError(
            f"no {path}; run `python -m analysis.epf backtest --markets {name}`"
        )
    return pl.read_parquet(path), json.loads(path.with_suffix(".json").read_text())
