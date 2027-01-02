"""Stage 4: forecast the system price 1 to 7 days ahead and score it.

Information set: at origin day T the prices through delivery day T are known.
Every per-slot feature of a target day d comes from d-7 or earlier, and the
level features stop at T, so nothing after T reaches a forecast.
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import date
from typing import Any

import jpholiday
import numpy as np
import polars as pl
from sklearn.ensemble import HistGradientBoostingRegressor

from analysis.jepx.periods import SLOTS, last_complete_fiscal_year

HORIZONS = range(1, 8)
# The oldest price a sample needs: 35 days before its origin.
HISTORY_DAYS = 34
PRICE_FLOOR = 0.01
# The last columns of ``Samples.features`` are prices, from price_features().
PRICE_FEATURE_COUNT = 8
METHODS = ("naive", "avg4w", "persistence", "model")
MODEL_PARAMS: Mapping[str, Any] = {
    "loss": "absolute_error",
    "learning_rate": 0.05,
    "max_iter": 300,
    "max_leaf_nodes": 63,
    "min_samples_leaf": 300,
    "early_stopping": False,
    "random_state": 0,
}


@dataclass(frozen=True)
class PriceGrid:
    """Consecutive delivery days and their prices, shaped (days, 48)."""

    days: tuple[date, ...]
    prices: np.ndarray


@dataclass(frozen=True)
class Samples:
    """One row per (origin, horizon, slot)."""

    features: np.ndarray
    actual: np.ndarray
    naive: np.ndarray
    avg4w: np.ndarray
    persistence: np.ndarray
    target_day: np.ndarray
    horizon: np.ndarray
    slot: np.ndarray


def price_grid(system: pl.DataFrame) -> PriceGrid:
    ordered = system.sort("delivery_date", "time_code")
    days = ordered["delivery_date"].unique(maintain_order=True).to_list()
    slots = np.tile(np.arange(1, SLOTS + 1), len(days))
    if not np.array_equal(ordered["time_code"].to_numpy(), slots):
        raise ValueError(f"every delivery day needs each of its {SLOTS} slots once")
    if (days[-1] - days[0]).days + 1 != len(days):
        raise ValueError("delivery days must be consecutive")
    values = ordered["system_price"].to_numpy().reshape(len(days), SLOTS)
    return PriceGrid(tuple(days), values)


def _is_new_year(day: date) -> bool:
    return (day.month == 12 and day.day >= 29) or (day.month == 1 and day.day <= 3)


def _is_obon(day: date) -> bool:
    return day.month == 8 and 13 <= day.day <= 16


def _day_flags(day: date) -> tuple[float, float, float]:
    return (
        float(jpholiday.is_holiday(day)),
        float(_is_new_year(day)),
        float(_is_obon(day)),
    )


def is_special_day(day: date) -> bool:
    """A national holiday, the new year days or Obon."""
    return any(_day_flags(day))


def _calendar_features(day: date, week_before: date, horizon: int) -> list[float]:
    angle = 2 * np.pi * day.timetuple().tm_yday / 365.25
    return [
        horizon,
        day.weekday(),
        day.month,
        np.sin(angle),
        np.cos(angle),
        *_day_flags(day),
        sum(_day_flags(week_before)),
    ]


def price_features(prices: np.ndarray, origin: int, target: int) -> list[np.ndarray]:
    """PRICE_FEATURE_COUNT columns per slot, from prices shaped (days, slots)."""
    lags = np.stack([prices[target - 7 * weeks] for weeks in (1, 2, 3, 4)])
    base = lags.mean(axis=0)
    last_week = prices[origin - 6 : origin + 1]
    month_before = prices[origin - HISTORY_DAYS : origin - 6]
    return [
        base,
        lags[0] - base,
        lags[1] - base,
        lags.std(axis=0),
        prices[origin] - base,
        last_week.mean(axis=0) - base,
        np.full(base.shape, prices[origin].mean() - base.mean()),
        np.full(base.shape, last_week.mean() - month_before.mean()),
    ]


def build_samples(
    grid: PriceGrid, first_origin: int, last_origin: int, last_target: int
) -> Samples:
    """Samples for every origin in the range, for targets up to ``last_target``."""
    if first_origin < HISTORY_DAYS:
        raise ValueError(f"an origin needs {HISTORY_DAYS} days of history before it")
    prices = grid.prices
    slots = np.arange(SLOTS)
    rows: dict[str, list[np.ndarray]] = {name: [] for name in Samples.__annotations__}
    for origin in range(first_origin, last_origin + 1):
        for horizon in HORIZONS:
            target = origin + horizon
            if target > last_target:
                break
            calendar = _calendar_features(
                grid.days[target], grid.days[target - 7], horizon
            )
            by_slot = price_features(prices, origin, target)
            columns = [slots, *(np.full(SLOTS, value) for value in calendar), *by_slot]
            rows["features"].append(np.stack(columns, axis=1))
            rows["actual"].append(prices[target])
            rows["naive"].append(prices[target - 7])
            rows["avg4w"].append(by_slot[0])
            rows["persistence"].append(prices[origin])
            rows["target_day"].append(np.full(SLOTS, target))
            rows["horizon"].append(np.full(SLOTS, horizon))
            rows["slot"].append(slots + 1)
    joined = {name: np.concatenate(parts) for name, parts in rows.items()}
    joined["features"] = joined["features"].astype(np.float32)
    return Samples(**joined)


def _predict_year(
    grid: PriceGrid,
    train_origin: int,
    start: int,
    end: int,
    params: Mapping[str, Any],
) -> pl.DataFrame:
    """Train on targets before ``start``, then predict targets ``start..end``."""
    train = build_samples(grid, train_origin, start - 2, start - 1)
    model = HistGradientBoostingRegressor(**params)
    model.fit(train.features, train.actual - train.avg4w)
    test = build_samples(grid, start - max(HORIZONS), end - 1, end)
    keep = test.target_day >= start
    predicted = np.maximum(test.avg4w + model.predict(test.features), PRICE_FLOOR)
    return pl.DataFrame(
        {
            "day": [grid.days[i] for i in test.target_day[keep]],
            "h": test.horizon[keep],
            "slot": test.slot[keep],
            "actual": test.actual[keep],
            "naive": test.naive[keep],
            "avg4w": test.avg4w[keep],
            "persistence": test.persistence[keep],
            "model": predicted[keep],
        }
    )


def scored_years(
    grid: PriceGrid, first_test_year: int
) -> Iterator[tuple[int, int, int]]:
    """Each fiscal year to score, with the indexes of its first and last day."""
    index = {day: i for i, day in enumerate(grid.days)}
    last = grid.days[-1]
    for year in range(first_test_year, last_complete_fiscal_year(last) + 2):
        start = date(year, 4, 1)
        if start > last:
            break
        yield year, index[start], index[min(date(year + 1, 3, 31), last)]


def backtest(
    grid: PriceGrid,
    first_test_year: int = 2023,
    train_start: date = date(2016, 4, 1),
    params: Mapping[str, Any] | None = None,
) -> pl.DataFrame:
    """Each fiscal year from ``first_test_year``, trained only on what precedes it."""
    train_origin = grid.days.index(train_start)
    frames = []
    for year, start, end in scored_years(grid, first_test_year):
        frame = _predict_year(
            grid, train_origin, start, end, {**MODEL_PARAMS, **(params or {})}
        )
        frames.append(frame.with_columns(pl.lit(year).alias("fy")))
    if not frames:
        raise ValueError(f"no data in fiscal year {first_test_year} or later")
    return pl.concat(frames)


def error_table(
    predictions: pl.DataFrame, by: str | list[str], methods: Sequence[str] = METHODS
) -> pl.DataFrame:
    """Mean and median absolute error of every method, in yen per kWh."""
    errors = [(pl.col(name) - pl.col("actual")).abs() for name in methods]
    pairs = list(zip(methods, errors, strict=True))
    return (
        predictions.group_by(by)
        .agg(
            *(error.mean().alias(f"mae_{name}") for name, error in pairs),
            *(error.median().alias(f"med_{name}") for name, error in pairs),
        )
        .sort(by)
    )
