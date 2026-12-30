"""Stage 8: Prophet, to compare with. It is not one of the averaged models.

Its default settings plus Japan's holidays, fitted again every day on the last
two years, because it reads no recent price as an input: a fit once a year, like
the others get, would leave it without this year's prices.
"""

from __future__ import annotations

import importlib
import logging
import os
from collections.abc import Sequence
from concurrent.futures import ProcessPoolExecutor
from datetime import date, datetime, timedelta
from multiprocessing import get_context
from typing import Any

import numpy as np

from analysis.jepx.forecast import HORIZONS, PRICE_FLOOR, SLOTS, PriceGrid

TRAIN_DAYS = 730
WORKERS = 6
SLOT_MINUTES = 30


def _times(first: date, days: int) -> list[datetime]:
    midnight = datetime.combine(first, datetime.min.time())
    step = timedelta(minutes=SLOT_MINUTES)
    return [midnight + step * index for index in range(days * SLOTS)]


def _prophet() -> Any:
    """Loaded on use, so that the rest of the analysis runs without it."""
    try:
        return importlib.import_module("prophet").Prophet
    except ImportError as error:
        raise RuntimeError("run `uv sync --group models` first") from error


def forecast_week(last_day: date, prices: np.ndarray) -> np.ndarray:
    """The seven days after ``last_day``, shaped (7, 48), from (days, 48) prices."""
    pandas = importlib.import_module("pandas")
    logging.getLogger("cmdstanpy").setLevel(logging.ERROR)
    first = last_day - timedelta(days=len(prices) - 1)
    known = pandas.DataFrame({"ds": _times(first, len(prices)), "y": prices.ravel()})
    # Only the forecast itself is read, so its uncertainty is not simulated.
    model = _prophet()(uncertainty_samples=0)
    model.add_country_holidays(country_name="JP")
    model.fit(known, seed=0)
    ahead = pandas.DataFrame(
        {"ds": _times(last_day + timedelta(days=1), len(HORIZONS))}
    )
    forecast = model.predict(ahead)["yhat"].to_numpy()
    return np.maximum(forecast.reshape(len(HORIZONS), SLOTS), PRICE_FLOOR)


def _one(task: tuple[date, np.ndarray]) -> np.ndarray:
    return forecast_week(*task)


def prophet_forecasts(
    grid: PriceGrid, start: int, end: int, train_days: int = TRAIN_DAYS
) -> np.ndarray:
    """Targets ``start..end``, shaped (target days, days ahead, 48)."""
    origins = range(start - max(HORIZONS), end)
    if origins[0] - train_days + 1 < 0:
        raise ValueError(f"Prophet needs {train_days} days before each forecast")
    tasks = [
        (grid.days[origin], grid.prices[origin - train_days + 1 : origin + 1])
        for origin in origins
    ]
    weeks = _run(tasks)
    result = np.empty((end - start + 1, len(HORIZONS), SLOTS))
    for origin, week in zip(origins, weeks, strict=True):
        for ahead, horizon in enumerate(HORIZONS):
            target = origin + horizon
            if start <= target <= end:
                result[target - start, ahead] = week[ahead]
    return result


def _run(tasks: Sequence[tuple[date, np.ndarray]]) -> list[np.ndarray]:
    if len(tasks) <= len(HORIZONS):
        return [_one(task) for task in tasks]
    # Fresh processes: a fork would copy the threads of Polars and OpenMP.
    workers = min(WORKERS, os.cpu_count() or 1)
    with ProcessPoolExecutor(workers, mp_context=get_context("spawn")) as pool:
        return list(pool.map(_one, tasks, chunksize=8))
