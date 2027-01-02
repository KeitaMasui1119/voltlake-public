"""Stage 10: LASSO learned again every day, on the last days only.

Stage 8's models learn once a year from everything before it. The open benchmark
of stage 9 is won by averaging LASSO over short and long windows, so these runs
add the short ones. One day ahead only. See docs/design/jepx-short-windows.md.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import replace
from datetime import date

import numpy as np
import polars as pl

from analysis.jepx.forecast import price_grid, scored_years
from analysis.jepx.forecast_weather import FIRST_TEST_YEAR, TRAIN_START
from analysis.jepx.load import system_prices
from analysis.jepx.model_days import Rows, build_rows
from analysis.jepx.models import THREE_YEARS, Lasso
from analysis.jepx.models_backtest import Details, _long
from analysis.jepx.weather_leads import lead_grids

# Days to learn from. The first two are the benchmark's short windows, and the
# ones that are judged; the long ones show what relearning every day does alone.
WINDOWS: Mapping[str, int | None] = {
    "lasso_56": 56,
    "lasso_84": 84,
    "lasso_3y": THREE_YEARS,
    "lasso_all": None,
}
ADDED = ("lasso_56", "lasso_84")
# Learned once a year, like stage 8's LASSO, but with the penalty chosen on the day
# ahead alone. Added after the results were seen: it tells the two changes apart.
ONCE_A_YEAR: Mapping[str, int | None] = {"lasso_3y_once": THREE_YEARS}
SAVED: Mapping[str, int | None] = {**WINDOWS, **ONCE_A_YEAR}
# Strongest first, as the path of coefficients is walked. Stage 8's eight, and one
# more above them: few days to learn from ask for a stronger one.
PENALTIES = (0.058, *sorted(Lasso().penalties, reverse=True))


def day_ahead(rows: Rows) -> Rows:
    """One row per target day, without the slot inputs, which LASSO never reads."""
    kept = rows.where(rows.horizon == 1)
    return replace(kept, slots=kept.slots[:, :, :0])


def known_days(rows: Rows, day: int, window: int | None) -> Rows:
    """The last ``window`` days whose price is known when ``day`` is forecast."""
    first = rows.target.min() if window is None else day - window
    return rows.where((rows.target >= first) & (rows.target < day))


def daily_forecasts(
    rows: Rows, window: int | None, targets: np.ndarray, penalties: Sequence[float]
) -> np.ndarray:
    """Shaped (penalties, days, slots); every day has its own model."""
    lasso = Lasso()
    by_day = []
    for day in targets:
        asked = rows.where(rows.target == day)
        predictors = lasso.paths(known_days(rows, day, window), penalties)
        by_day.append(np.concatenate([predict(asked) for predict in predictors]))
    return np.stack(by_day, axis=1)


def yearly_forecasts(
    rows: Rows, window: int | None, targets: np.ndarray, penalties: Sequence[float]
) -> np.ndarray:
    """The same shape, from one model learned before the first of ``targets``."""
    asked = rows.where(np.isin(rows.target, targets))
    predictors = Lasso().paths(known_days(rows, targets[0], window), penalties)
    return np.stack([predict(asked) for predict in predictors])


def best_penalties(
    forecasts: np.ndarray, actual: np.ndarray, years: np.ndarray
) -> dict[int, int]:
    """Per year but the first, the penalty with the least error the year before."""
    errors = np.abs(forecasts - actual).mean(axis=2)
    return {
        int(year): int(errors[:, years == year - 1].mean(axis=1).argmin())
        for year in np.unique(years)[1:]
    }


def run_window(
    name: str,
    prices: pl.DataFrame,
    leads: pl.DataFrame,
    first_year: int = FIRST_TEST_YEAR,
    train_start: date = TRAIN_START,
    penalties: Sequence[float] = PENALTIES,
) -> tuple[pl.DataFrame, Details]:
    """A window's forecasts from the year before ``first_year``, which the weights
    learn from, and per fiscal year the penalty chosen and why."""
    window = SAVED[name]
    grid = price_grid(system_prices(prices))
    index = grid.days.index
    rows = day_ahead(build_rows(grid, lead_grids(leads, grid.days), index(train_start)))
    spans = list(scored_years(grid, first_year - 2))
    targets = np.arange(spans[0][1], spans[-1][2] + 1)
    years = np.concatenate([np.full(end - start + 1, y) for y, start, end in spans])

    if name in ONCE_A_YEAR:
        forecasts = np.concatenate(
            [
                yearly_forecasts(rows, window, targets[years == year], penalties)
                for year in np.unique(years)
            ],
            axis=1,
        )
    else:
        forecasts = daily_forecasts(rows, window, targets, penalties)
    actual = grid.prices[targets]
    errors = np.abs(forecasts - actual).mean(axis=2)
    frames, details = [], {}
    for year, best in best_penalties(forecasts, actual, years).items():
        asked, before = years == year, years == year - 1
        days = targets[asked]
        frames.append(
            _long(
                grid,
                year,
                days,
                np.ones(len(days), dtype=np.int64),
                actual[asked],
                forecasts[best, asked],
            )
        )
        details[str(year)] = {
            "setting": {"window": window, "penalty": penalties[best]},
            "practice": [
                [{"window": window, "penalty": penalty}, float(error)]
                for penalty, error in zip(
                    penalties, errors[:, before].mean(axis=1), strict=True
                )
            ],
        }
    return pl.concat(frames), details
