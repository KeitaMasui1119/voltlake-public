"""Another market's days in the form the stage 8 models read.

The same inputs as for JEPX, one day ahead. The two published forecasts stand
where the weather forecasts do. What a row knows: prices through the day before,
and the two forecasts for the day itself, which were made the day before.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import replace
from datetime import date

import holidays
import numpy as np

from analysis.epf.data import HOURS, Market
from analysis.jepx.forecast import HISTORY_DAYS, price_features
from analysis.jepx.forecast_weather import REFERENCE_WEEKS, recent_level
from analysis.jepx.model_days import (
    CALENDAR,
    PRICE,
    WEATHER,
    Rows,
    price_columns,
)

# The day before it needs the prices of the 34 days before that.
FIRST_TARGET = HISTORY_DAYS + 1
HOURS_IN_BLOCK = 3


def _is_year_end(day: date) -> bool:
    return (day.month, day.day) >= (12, 24) or (day.month, day.day) == (1, 1)


def _calendar(market: Market) -> np.ndarray:
    """Per day: weekday, month, the season twice, holiday, year end, and how many
    of the last two held a week before."""
    years = range(market.days[0].year, market.days[-1].year + 1)
    public = holidays.country_holidays(market.country, years=years)
    flags = np.array(
        [[day in public, _is_year_end(day)] for day in market.days], dtype=np.float64
    )
    week_before = np.zeros(len(flags))
    week_before[7:] = flags[:-7].sum(axis=1)
    angle = np.array(
        [2 * np.pi * day.timetuple().tm_yday / 365.25 for day in market.days]
    )
    return np.column_stack(
        [
            [day.weekday() for day in market.days],
            [day.month for day in market.days],
            np.sin(angle),
            np.cos(angle),
            flags,
            week_before,
        ]
    )


def _calendar_columns(calendar: np.ndarray) -> np.ndarray:
    """Weekday and month as 0/1 columns, for the models that read a day at once."""
    weekday, month = calendar[:, [0]], calendar[:, [1]]
    return np.hstack(
        [weekday == np.arange(7), month == np.arange(1, 13), calendar[:, 2:]]
    ).astype(np.float64)


def _with_change(values: np.ndarray, target: np.ndarray) -> np.ndarray:
    """The target days' values, and those minus their four reference weeks."""
    usual = np.mean([values[target - 7 * week] for week in REFERENCE_WEEKS], axis=0)
    return np.concatenate([values[target], values[target] - usual], axis=-1)


def _three_hour_means(drivers: np.ndarray) -> np.ndarray:
    blocks = drivers.reshape(len(drivers), HOURS // HOURS_IN_BLOCK, HOURS_IN_BLOCK, -1)
    return blocks.mean(axis=2).reshape(len(drivers), -1)


def _slot_inputs(
    market: Market, calendar: np.ndarray, level: np.ndarray, target: np.ndarray
) -> np.ndarray:
    """What the tree models read, one line per hour."""
    shape = (len(target), HOURS)
    of_day = np.broadcast_to(calendar[target][:, None], (*shape, calendar.shape[1]))
    hour = np.broadcast_to(np.arange(HOURS)[None, :, None], (*shape, 1))
    prices = np.stack(
        [
            np.stack(price_features(market.prices, day - 1, day), axis=1)
            for day in target
        ]
    )
    return np.concatenate(
        [
            hour,
            of_day,
            prices / level[:, None, None],
            _with_change(market.drivers, target),
        ],
        axis=2,
    ).astype(np.float32)


def build_rows(market: Market) -> Rows:
    """Every day from the 36th, seen from the day before it."""
    target = np.arange(FIRST_TARGET, len(market.days))
    level = recent_level(market.prices)[target - 1]
    if not (level > 0).all():
        raise ValueError(f"{market.name} has a price level that is not above zero")
    calendar = _calendar(market)
    base = np.mean(
        [market.prices[target - 7 * week] for week in REFERENCE_WEEKS], axis=0
    )
    rows = Rows(
        origin=target - 1,
        target=target,
        horizon=np.ones(len(target), dtype=int),
        level=level,
        base=base,
        actual=market.prices[target],
        slots=_slot_inputs(market, calendar, level, target),
        days={},
        floor=-np.inf,
    )
    days: Mapping[str, np.ndarray] = {
        PRICE: price_columns(market.prices, base, level, rows),
        CALENDAR: _calendar_columns(calendar[target]),
        WEATHER: _with_change(_three_hour_means(market.drivers), target),
    }
    return replace(rows, days=days)
