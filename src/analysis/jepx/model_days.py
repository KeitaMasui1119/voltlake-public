"""Stage 8: what every compared model reads, one row per origin and days ahead.

The tree models read ``Rows.slots``, the stage 4b inputs of each slot. The
others read ``day_inputs()``, one line per row that holds the days' whole price
curves. Both come from the same prices, calendar and weather forecasts, all known
by 00:00 JST of the origin day. See docs/design/jepx-model-ensemble.md.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass, replace

import numpy as np

from analysis.jepx.forecast import (
    HORIZONS,
    PRICE_FEATURE_COUNT,
    PRICE_FLOOR,
    SLOTS,
    PriceGrid,
    build_samples,
)
from analysis.jepx.forecast_weather import (
    REFERENCE_WEEKS,
    Weather,
    model_inputs,
    recent_level,
)
from analysis.jepx.weather_leads import LEAD_VARIABLES

PRICE, CALENDAR, WEATHER = "price", "calendar", "weather"
GROUPS = (PRICE, CALENDAR, WEATHER)
SLOT_COLUMN, HORIZON_COLUMN, WEEKDAY_COLUMN, MONTH_COLUMN = range(4)
SLOTS_IN_BLOCK = 6  # three hours
# Fewer days with weather than this say nothing about its usual spread.
MIN_SCALED_ROWS = 30


@dataclass(frozen=True)
class Rows:
    """One row per (origin, days ahead); prices are in yen per kWh.

    The models take the slots of a day, the days ahead and the lowest price from
    here, so that stage 9 can give them hourly prices of other markets.
    """

    origin: np.ndarray
    target: np.ndarray
    horizon: np.ndarray
    level: np.ndarray
    base: np.ndarray  # (rows, 48): the four-week mean
    actual: np.ndarray  # (rows, 48)
    slots: np.ndarray  # (rows, 48, inputs)
    days: Mapping[str, np.ndarray]  # per group, (rows, inputs)
    floor: float = PRICE_FLOOR

    @property
    def change(self) -> np.ndarray:
        """What the models learn: the change from the base, compressed."""
        return np.arcsinh((self.actual - self.base) / self.level[:, None])

    def to_yen(self, change: np.ndarray) -> np.ndarray:
        return np.maximum(self.base + self.level[:, None] * np.sinh(change), self.floor)

    def where(self, keep: np.ndarray) -> Rows:
        return Rows(
            origin=self.origin[keep],
            target=self.target[keep],
            horizon=self.horizon[keep],
            level=self.level[keep],
            base=self.base[keep],
            actual=self.actual[keep],
            slots=self.slots[keep],
            days={name: values[keep] for name, values in self.days.items()},
            floor=self.floor,
        )


def price_columns(
    prices: np.ndarray, base: np.ndarray, level: np.ndarray, rows: Rows
) -> np.ndarray:
    """The curves of the origin, the two days before it and a week before the target.

    Each as its distance from the base, then the base itself, in units of the level.
    """
    days = (rows.origin, rows.origin - 1, rows.origin - 2, rows.target - 7)
    unit = level[:, None]
    curves = [np.arcsinh((prices[day] - base) / unit) for day in days]
    return np.hstack([*curves, np.arcsinh(base / unit - 1)])


def _calendar_columns(slots: np.ndarray) -> np.ndarray:
    """The slots' calendar without the slot, weekday and month as 0/1 columns."""
    first = slots[:, 0, :-PRICE_FEATURE_COUNT]
    weekday, month = first[:, WEEKDAY_COLUMN], first[:, MONTH_COLUMN]
    return np.hstack(
        [
            first[:, [HORIZON_COLUMN]],
            weekday[:, None] == np.arange(7),
            month[:, None] == np.arange(1, 13),
            first[:, MONTH_COLUMN + 1 :],
        ]
    ).astype(np.float64)


def _weather_columns(weather: Weather, rows: Rows) -> np.ndarray:
    """Three-hour means of the forecast, and of it minus its four reference weeks."""
    blocks = SLOTS // SLOTS_IN_BLOCK
    width = blocks * len(LEAD_VARIABLES)
    columns = np.full((len(rows.target), 2 * width), np.nan)
    for horizon in HORIZONS:
        lead = weather.get(horizon + 1)
        if lead is None:
            continue
        mean = lead.reshape(len(lead), blocks, SLOTS_IN_BLOCK, -1).mean(axis=2)
        daily = mean.reshape(len(lead), width)
        here = rows.horizon == horizon
        target = rows.target[here]
        usual = np.mean([daily[target - 7 * week] for week in REFERENCE_WEEKS], axis=0)
        columns[here] = np.hstack([daily[target], daily[target] - usual])
    # A day with part of its forecast is a day without one.
    columns[np.isnan(columns).any(axis=1)] = np.nan
    return columns


def build_rows(grid: PriceGrid, weather: Weather, first_origin: int) -> Rows:
    """Every origin from ``first_origin`` whose target the grid still holds."""
    last = len(grid.days) - 1
    samples = build_samples(grid, first_origin, last - 1, last)
    by_day = (-1, SLOTS)
    level = recent_level(grid.prices)
    target = samples.target_day.reshape(by_day)[:, 0]
    horizon = samples.horizon.reshape(by_day)[:, 0]
    base = samples.avg4w.reshape(by_day)
    slots = model_inputs(samples, level, weather).astype(np.float32)
    calendar = samples.features.reshape(-1, SLOTS, samples.features.shape[1])
    rows = Rows(
        origin=target - horizon,
        target=target,
        horizon=horizon,
        level=level[target - horizon],
        base=base,
        actual=samples.actual.reshape(by_day),
        slots=slots.reshape(-1, SLOTS, slots.shape[1]),
        days={},
    )
    return replace(
        rows,
        days={
            PRICE: price_columns(grid.prices, base, rows.level, rows),
            CALENDAR: _calendar_columns(calendar),
            WEATHER: _weather_columns(weather, rows),
        },
    )


@dataclass(frozen=True)
class Scaler:
    """Centre and scale learned from the rows that have a value."""

    mean: np.ndarray
    spread: np.ndarray  # 0 for a column that says nothing
    low: np.ndarray
    high: np.ndarray

    def apply(self, values: np.ndarray) -> np.ndarray:
        """Missing becomes 0, the mean; beyond what was learned, the edge."""
        held = np.clip(values, self.low, self.high)
        scale = np.where(self.spread > 0, self.spread, 1.0)
        scaled = np.where(self.spread > 0, (held - self.mean) / scale, 0.0)
        return np.where(np.isnan(values), 0.0, scaled)


def fit_scaler(values: np.ndarray) -> Scaler:
    seen = values[~np.isnan(values).any(axis=1)]
    width = values.shape[1]
    if len(seen) < MIN_SCALED_ROWS and len(seen) < len(values):
        zeros = np.zeros(width)
        return Scaler(zeros, zeros, zeros, zeros)
    return Scaler(
        seen.mean(axis=0), seen.std(axis=0), seen.min(axis=0), seen.max(axis=0)
    )


def day_inputs(train: Rows) -> Callable[[Rows], np.ndarray]:
    """The scaled day columns, ending in a mark for missing weather.

    The scale is learned from ``train`` alone.
    """
    scalers = {name: fit_scaler(train.days[name]) for name in GROUPS}
    marks = fit_scaler(np.isnan(train.days[WEATHER][:, :1]).astype(np.float64))

    def apply(rows: Rows) -> np.ndarray:
        missing = np.isnan(rows.days[WEATHER][:, :1]).astype(np.float64)
        columns = [scalers[name].apply(rows.days[name]) for name in GROUPS]
        return np.hstack([*columns, marks.apply(missing)])

    return apply


def shuffled(rows: Rows, group: str, rng: np.random.Generator) -> Rows:
    """The rows with one group of inputs taken from another day.

    Slot and days ahead stay, so shuffle rows of one horizon at a time.
    """
    order = rng.permutation(len(rows.target))
    calendar_end = rows.slots.shape[2] - PRICE_FEATURE_COUNT - 2 * len(LEAD_VARIABLES)
    price_end = calendar_end + PRICE_FEATURE_COUNT
    columns = {
        CALENDAR: slice(HORIZON_COLUMN + 1, calendar_end),
        PRICE: slice(calendar_end, price_end),
        WEATHER: slice(price_end, None),
    }[group]
    slots = rows.slots.copy()
    slots[:, :, columns] = rows.slots[order][:, :, columns]
    return replace(
        rows, slots=slots, days={**rows.days, group: rows.days[group][order]}
    )
