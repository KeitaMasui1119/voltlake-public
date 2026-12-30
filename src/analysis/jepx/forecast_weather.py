"""Stage 4b: the week-ahead forecast with a price level and weather forecasts.

Information set: at origin day T, what was known by 00:00 JST of T. That is the
prices through delivery day T and, for h days ahead, the weather forecast issued
h+1 days before. Seven days ahead would need eight, which the source does not
have, so it gets none. See docs/design/jepx-forecast-weather.md.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import date
from typing import Any

import numpy as np
import polars as pl
from sklearn.ensemble import HistGradientBoostingRegressor

from analysis.jepx.forecast import (
    HORIZONS,
    MODEL_PARAMS,
    PRICE_FEATURE_COUNT,
    PRICE_FLOOR,
    PriceGrid,
    Samples,
    backtest,
    build_samples,
    error_table,
    price_grid,
    scored_years,
)
from analysis.jepx.load import system_prices
from analysis.jepx.weather_leads import LEAD_VARIABLES, lead_grids

FIRST_TEST_YEAR = 2025
# The candidate has to win in both; fixed in the design before the results.
ADOPTION_YEARS = (2025, 2026)
TRAIN_START = date(2016, 4, 1)
LEVEL_DAYS = 28
REFERENCE_WEEKS = (1, 2, 3, 4)
RECENT_DAYS = 7
CURRENT = "current"
SCALED = "scaled"
CANDIDATE = "scaled_weather"
SIMPLE_METHODS = ("naive", "avg4w", "avg7d", "persistence")
COMPARED = (*SIMPLE_METHODS, CURRENT, SCALED, CANDIDATE)
GAINS = ((CURRENT, SCALED), (SCALED, CANDIDATE), (CURRENT, CANDIDATE))
SPIKE_QUANTILE = 0.95
DAYS_IN_BLOCK = 7
BOOTSTRAP_DRAWS = 4000
Weather = Mapping[int, np.ndarray]


def _trailing_mean(values: np.ndarray, days: int) -> np.ndarray:
    """Mean of the ``days`` rows through each row; NaN before there are enough."""
    result = np.full(values.shape, np.nan)
    windows = np.lib.stride_tricks.sliding_window_view(values, days, axis=0)
    result[days - 1 :] = windows.mean(axis=-1)
    return result


def recent_level(prices: np.ndarray) -> np.ndarray:
    """Per origin day, the mean price of the 28 days through it."""
    return _trailing_mean(prices.mean(axis=1), LEVEL_DAYS)


def weather_features(weather: Weather, samples: Samples) -> np.ndarray:
    """The forecast for each row's slot, and that minus its four reference weeks.

    The reference is what was forecast, equally far ahead, for the same slot 1 to
    4 weeks earlier: the days whose mean price the model predicts the change from.
    """
    width = len(LEAD_VARIABLES)
    features = np.full((len(samples.horizon), 2 * width), np.nan)
    for horizon in HORIZONS:
        lead = weather.get(horizon + 1)
        if lead is None:
            continue
        rows = samples.horizon == horizon
        target, slot = samples.target_day[rows], samples.slot[rows] - 1
        forecast = lead[target, slot]
        reference = np.mean(
            [lead[target - 7 * weeks, slot] for weeks in REFERENCE_WEEKS], axis=0
        )
        features[rows] = np.hstack([forecast, forecast - reference])
    return features


def model_inputs(
    samples: Samples, level: np.ndarray, weather: Weather | None
) -> np.ndarray:
    """The stage 4 features with prices relative to the level, then the weather."""
    scale = level[samples.target_day - samples.horizon][:, None]
    calendar = samples.features[:, :-PRICE_FEATURE_COUNT]
    relative = samples.features[:, -PRICE_FEATURE_COUNT:] / scale
    parts = [calendar, relative]
    if weather is not None:
        parts.append(weather_features(weather, samples))
    return np.hstack(parts)


def _fit_predict(
    train: Samples,
    test: Samples,
    level: np.ndarray,
    weather: Weather | None,
    params: Mapping[str, Any],
) -> np.ndarray:
    """Learn the change from the 4-week mean, in units of the level.

    Weighting by the level keeps the loss an absolute error in yen.
    """
    train_scale = level[train.target_day - train.horizon]
    model = HistGradientBoostingRegressor(**params)
    model.fit(
        model_inputs(train, level, weather),
        (train.actual - train.avg4w) / train_scale,
        sample_weight=train_scale,
    )
    change = model.predict(model_inputs(test, level, weather))
    test_scale = level[test.target_day - test.horizon]
    return np.maximum(test.avg4w + test_scale * change, PRICE_FLOOR)


def quantile_column(quantile: float) -> str:
    return f"p{round(quantile * 100)}"


def _score_year(
    grid: PriceGrid,
    weather: Weather,
    train_origin: int,
    start: int,
    end: int,
    params: Mapping[str, Any],
    quantiles: Sequence[float],
) -> pl.DataFrame:
    """The new methods for targets ``start..end``, trained on what is before."""
    train = build_samples(grid, train_origin, start - 2, start - 1)
    test = build_samples(grid, start - max(HORIZONS), end - 1, end)
    level = recent_level(grid.prices)
    recent = _trailing_mean(grid.prices, RECENT_DAYS)
    origin = test.target_day - test.horizon
    return pl.DataFrame(
        {
            "day": [grid.days[i] for i in test.target_day],
            "h": test.horizon,
            "slot": test.slot,
            "avg7d": recent[origin, test.slot - 1],
            SCALED: _fit_predict(train, test, level, None, params),
            CANDIDATE: _fit_predict(train, test, level, weather, params),
            **{
                quantile_column(quantile): _fit_predict(
                    train,
                    test,
                    level,
                    weather,
                    {**params, "loss": "quantile", "quantile": quantile},
                )
                for quantile in quantiles
            },
        }
    ).filter(pl.col("day") >= grid.days[start])


def compare(
    grid: PriceGrid,
    weather: Weather,
    first_test_year: int = FIRST_TEST_YEAR,
    train_start: date = TRAIN_START,
    params: Mapping[str, Any] | None = None,
    quantiles: Sequence[float] = (),
) -> pl.DataFrame:
    """Every method on the same rows, one column each beside ``actual``.

    ``quantiles`` adds the candidate's forecast of each, fitted on its own.
    """
    settings = {**MODEL_PARAMS, **(params or {})}
    stage4 = backtest(grid, first_test_year, train_start, params)
    train_origin = grid.days.index(train_start)
    added = pl.concat(
        _score_year(grid, weather, train_origin, start, end, settings, quantiles)
        for _, start, end in scored_years(grid, first_test_year)
    )
    return stage4.rename({"model": CURRENT}).join(
        added, on=["day", "h", "slot"], how="left", validate="1:1"
    )


def with_spikes(predictions: pl.DataFrame) -> pl.DataFrame:
    """Mark the dearest 5% of each fiscal year's slots."""
    limits = (
        predictions.unique(["day", "slot"])
        .group_by("fy")
        .agg(pl.col("actual").quantile(SPIKE_QUANTILE, "linear").alias("spike_from"))
    )
    return predictions.join(limits, on="fy").with_columns(
        (pl.col("actual") >= pl.col("spike_from")).alias("spike")
    )


def weekly_interval(daily: np.ndarray) -> tuple[float, float, float]:
    """The mean of consecutive days' values, with a 95% interval.

    The interval resamples whole weeks, because nearby days are alike.
    """
    weeks = len(daily) // DAYS_IN_BLOCK
    blocks = daily[: weeks * DAYS_IN_BLOCK].reshape(weeks, DAYS_IN_BLOCK).mean(axis=1)
    draws = np.random.default_rng(0).choice(blocks, (BOOTSTRAP_DRAWS, weeks))
    low, high = np.quantile(draws.mean(axis=1), [0.025, 0.975])
    return float(daily.mean()), float(low), float(high)


def gain_interval(
    predictions: pl.DataFrame, reference: str, method: str
) -> tuple[float, float, float]:
    """How much ``method`` lowers the mean absolute error, with a 95% interval."""
    actual = pl.col("actual")
    gain = (pl.col(reference) - actual).abs() - (pl.col(method) - actual).abs()
    daily = predictions.group_by("day").agg(gain.mean().alias("gain")).sort("day")
    return weekly_interval(daily["gain"].to_numpy())


def gain_table(predictions: pl.DataFrame) -> pl.DataFrame:
    """``gain_interval`` of each step, per fiscal year and days ahead."""
    rows = []
    for (year, horizon), part in predictions.group_by(["fy", "h"]):
        for reference, method in GAINS:
            gain, low, high = gain_interval(part, reference, method)
            rows.append(
                {
                    "fy": year,
                    "h": horizon,
                    "step": f"{reference} -> {method}",
                    "gain": gain,
                    "low": low,
                    "high": high,
                }
            )
    return pl.DataFrame(rows).sort("step", "fy", "h")


def is_adopted(predictions: pl.DataFrame) -> bool | None:
    """The rule fixed before the results: one day ahead, best in both years.

    The candidate's mean absolute error must be below that of every simple
    method and of the current model. None when either year is not there.
    """
    scored = predictions.filter((pl.col("h") == 1) & pl.col("fy").is_in(ADOPTION_YEARS))
    table = error_table(scored, "fy", COMPARED)
    if table.height != len(ADOPTION_YEARS):
        return None
    rivals = [f"mae_{name}" for name in (*SIMPLE_METHODS, CURRENT)]
    wins = pl.col(f"mae_{CANDIDATE}") < pl.min_horizontal(rivals)
    return bool(table.select(wins.all()).item())


def _verdict(adopted: bool | None) -> str:
    if adopted is None:
        needed = " and ".join(f"FY{year}" for year in ADOPTION_YEARS)
        return f"adopted: undecided, needs {needed}"
    return f"adopted: {'yes' if adopted else 'no'}"


def _format(title: str, table: pl.DataFrame) -> str:
    with pl.Config(tbl_rows=60, tbl_cols=20, tbl_width_chars=220, float_precision=3):
        return f"## {title}\n{table}"


def _errors(predictions: pl.DataFrame, by: list[str], measure: str) -> pl.DataFrame:
    table = error_table(predictions, by, COMPARED)
    return table.select(
        *by, *(pl.col(f"{measure}_{name}").alias(name) for name in COMPARED)
    )


def run_forecast_weather(
    prices: pl.DataFrame,
    leads: pl.DataFrame,
    first_test_year: int = FIRST_TEST_YEAR,
    train_start: date = TRAIN_START,
    params: Mapping[str, Any] | None = None,
) -> str:
    """Score every method and return the tables as text."""
    grid = price_grid(system_prices(prices))
    weather = lead_grids(leads, grid.days)
    scored = with_spikes(compare(grid, weather, first_test_year, train_start, params))
    return "\n\n".join(
        [
            f"data through {grid.days[-1]}, yen per kWh",
            _format("mean absolute error", _errors(scored, ["fy"], "mae")),
            _format("by horizon", _errors(scored, ["fy", "h"], "mae")),
            _format("by horizon, median", _errors(scored, ["fy", "h"], "med")),
            _format("by spike", _errors(scored, ["fy", "h", "spike"], "mae")),
            _format("gain with 95% interval", gain_table(scored)),
            _verdict(is_adopted(scored)),
        ]
    )
