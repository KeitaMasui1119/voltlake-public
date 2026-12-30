"""Stage 8: run one model over the judged years and save what it forecast.

Each run is saved on its own, because they take from seconds to an hour. The
averaged models are also run for the year before the first judged one: some ways
of averaging learn from it.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from datetime import date
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl

from analysis.jepx.forecast import SLOTS, PriceGrid, price_grid, scored_years
from analysis.jepx.forecast_weather import (
    FIRST_TEST_YEAR,
    TRAIN_START,
    Weather,
    compare,
)
from analysis.jepx.load import system_prices
from analysis.jepx.model_days import GROUPS, Rows, build_rows, shuffled
from analysis.jepx.models import (
    MEMBERS,
    Predictor,
    YearForecast,
    forecast_year,
    mean_absolute_error,
)
from analysis.jepx.models_prophet import prophet_forecasts
from analysis.jepx.weather_leads import lead_grids

BASELINE, PROPHET = "baseline", "prophet"
RUNS = (BASELINE, *MEMBERS, PROPHET)
SHUFFLES = 5
Details = Mapping[str, Mapping[str, Any]]


def _long(
    grid: PriceGrid,
    year: int,
    target: np.ndarray,
    horizon: np.ndarray,
    actual: np.ndarray,
    forecast: np.ndarray,
) -> pl.DataFrame:
    """One row per slot, from arrays shaped (rows, 48)."""
    return pl.DataFrame(
        {
            "day": [grid.days[index] for index in np.repeat(target, SLOTS)],
            "h": np.repeat(horizon, SLOTS),
            "slot": np.tile(np.arange(1, SLOTS + 1), len(target)),
            "actual": actual.ravel(),
            "forecast": forecast.ravel(),
        }
    ).select(pl.lit(year).cast(pl.Int32).alias("fy"), pl.all())


def importance(predict: Predictor, rows: Rows) -> dict[str, float]:
    """How much the day-ahead error grows when a group comes from another day.

    The four-week mean that every forecast starts from stays in place, so this
    is what the inputs add to it.
    """
    day_ahead = rows.where(rows.horizon == 1)
    usual = mean_absolute_error(predict(day_ahead), day_ahead)
    rng = np.random.default_rng(0)
    grown = {
        group: [
            mean_absolute_error(predict(shuffled(day_ahead, group, rng)), day_ahead)
            for _ in range(SHUFFLES)
        ]
        for group in GROUPS
    }
    return {group: float(np.mean(errors)) - usual for group, errors in grown.items()}


def _details(result: YearForecast, *, judged: bool) -> dict[str, Any]:
    details: dict[str, Any] = {
        "setting": dict(result.setting),
        "practice": [[dict(setting), error] for setting, error in result.practice],
    }
    if judged:
        details["importance"] = importance(result.predict, result.rows)
    return details


def _run_member(
    name: str, grid: PriceGrid, weather: Weather, first_year: int, train_start: date
) -> tuple[pl.DataFrame, Details]:
    index = grid.days.index
    rows = build_rows(grid, weather, index(train_start))
    frames, details = [], {}
    for year, start, end in scored_years(grid, first_year - 1):
        practice_start = index(date(year - 1, 4, 1))
        result = forecast_year(MEMBERS[name], rows, practice_start, start, end)
        asked = result.rows
        frames.append(
            _long(
                grid, year, asked.target, asked.horizon, asked.actual, result.forecast
            )
        )
        details[str(year)] = _details(result, judged=year >= first_year)
    return pl.concat(frames), details


def _run_prophet(grid: PriceGrid, first_year: int) -> pl.DataFrame:
    frames = []
    for year, start, end in scored_years(grid, first_year):
        cube = prophet_forecasts(grid, start, end)
        days, horizons, _ = cube.shape
        target = np.repeat(np.arange(start, end + 1), horizons)
        horizon = np.tile(np.arange(1, horizons + 1), days)
        forecast = cube.reshape(-1, SLOTS)
        frames.append(_long(grid, year, target, horizon, grid.prices[target], forecast))
    return pl.concat(frames)


def run_model(
    name: str,
    prices: pl.DataFrame,
    leads: pl.DataFrame,
    first_year: int = FIRST_TEST_YEAR,
    train_start: date = TRAIN_START,
) -> tuple[pl.DataFrame, Details]:
    """A run's forecasts, and per fiscal year what it chose and why."""
    grid = price_grid(system_prices(prices))
    if name == PROPHET:
        return _run_prophet(grid, first_year), {}
    weather = lead_grids(leads, grid.days)
    if name == BASELINE:
        return compare(grid, weather, first_year, train_start), {}
    return _run_member(name, grid, weather, first_year, train_start)


def _path(folder: Path, name: str, until: date) -> Path:
    return folder / f"{name}_{until}.parquet"


def write_run(
    frame: pl.DataFrame, details: Details, folder: Path, name: str, until: date
) -> Path:
    last = frame["day"].max()
    if last != until:
        raise ValueError(f"{name} ends on {last}, not on {until}")
    folder.mkdir(parents=True, exist_ok=True)
    path = _path(folder, name, until)
    frame.write_parquet(path)
    path.with_suffix(".json").write_text(json.dumps(details, indent=1))
    return path


def read_runs(
    folder: Path, until: date
) -> tuple[dict[str, pl.DataFrame], dict[str, Details]]:
    paths = {name: _path(folder, name, until) for name in RUNS}
    missing = [name for name, path in paths.items() if not path.exists()]
    if missing:
        raise FileNotFoundError(
            f"no run through {until} for {', '.join(missing)}; run backtest-models"
        )
    frames = {name: pl.read_parquet(path) for name, path in paths.items()}
    details = {
        name: json.loads(path.with_suffix(".json").read_text())
        for name, path in paths.items()
    }
    return frames, details
