"""The stage 4b model on one origin day: the forecast that is kept, unscored.

Features, fit and information set are the evaluation's (forecast_weather). What
differs is the weather of the days ahead. There it is the ordinary forecast
fetched just before, in the place where the evaluation has the one issued h+1
days before; on average it is half a day newer. See
docs/design/jepx-forecast-daily.md.

Nothing here compares a forecast with a price of a later day, and nothing may
before the check of 2027-04-01 is done.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import date, datetime, timedelta
from typing import Any

import numpy as np
import polars as pl

from analysis.jepx.forecast import (
    HORIZONS,
    MODEL_PARAMS,
    PriceGrid,
    Samples,
    build_samples,
    price_grid,
)
from analysis.jepx.forecast_weather import (
    TRAIN_START,
    Weather,
    fit_predict,
    recent_level,
    weather_features,
)
from analysis.jepx.periods import SLOTS
from analysis.jepx.weather_leads import FIRST_DAY, LEAD_VARIABLES, LEADS, lead_grids

# Nothing was missing from the history when the model was evaluated, and the last
# day or two are not settled yet. Much less than that: the download is not done.
MIN_HISTORY_SHARE = 0.99


class MissingWeatherError(ValueError):
    """The weather is not there in the shape the model was evaluated with."""


def _with_days_ahead(grid: PriceGrid) -> PriceGrid:
    """The grid and the days to forecast after it, their prices missing."""
    days = [grid.days[-1] + timedelta(days=h) for h in HORIZONS]
    unknown = np.full((len(days), SLOTS), np.nan)
    return PriceGrid((*grid.days, *days), np.vstack([grid.prices, unknown]))


def leads_at_origin(
    leads: pl.DataFrame, issued: pl.DataFrame, origin: date
) -> pl.DataFrame:
    """The history through the origin day, then ``issued`` for the days ahead.

    ``leads`` is area_name, lead, time (JST) and the variables; ``issued`` the
    same without lead. A day h ahead reads lead h+1, so that is where its
    forecast goes, through the midnight that ends it: the last slots read the
    radiation stamped then.
    """
    midnight = datetime.combine(origin, datetime.min.time())
    ahead = pl.concat(
        issued.filter(
            pl.col("time").is_between(
                midnight + timedelta(days=lead - 1), midnight + timedelta(days=lead)
            )
        ).with_columns(pl.lit(lead, pl.Int32).alias("lead"))
        for lead in LEADS
    )
    past = (
        leads.with_columns(pl.col("lead").cast(pl.Int32))
        .filter(pl.col("time") <= midnight + timedelta(days=1))
        .join(ahead, on=["area_name", "lead", "time"], how="anti")
    )
    columns = ["area_name", "lead", "time", *LEAD_VARIABLES]
    return pl.concat([past.select(columns), ahead.select(columns)])


def _check_weather(
    weather: Weather, samples: Samples, days: tuple[date, ...], origin: int
) -> None:
    """Refuse a forecast with holes the evaluation did not have."""
    with_weather = samples.horizon < max(HORIZONS)
    if not np.isfinite(weather_features(weather, samples)[with_weather]).all():
        raise MissingWeatherError(
            f"weather is missing for the days after {days[origin]}, or for the same"
            " weekdays of the four weeks before them"
        )
    first = days.index(max(FIRST_DAY, days[0]))
    history = np.stack([weather[lead][first : origin + 1] for lead in LEADS])
    share = float(np.isfinite(history).mean())
    if share < MIN_HISTORY_SHARE:
        raise MissingWeatherError(
            f"only {share:.1%} of the history of forecasts is there;"
            " has its download finished?"
        )


def forecast_from(
    system: pl.DataFrame,
    leads: pl.DataFrame,
    issued: pl.DataFrame,
    train_start: date = TRAIN_START,
    params: Mapping[str, Any] | None = None,
) -> pl.DataFrame:
    """The seven days after the last price, 48 slots each, and the simple methods.

    ``system`` is the system price per delivery day and slot; its last day is the
    origin. The model learns from every target day through the origin.
    """
    known = price_grid(system)
    origin = len(known.days) - 1
    grid = _with_days_ahead(known)
    test = build_samples(grid, origin, origin, origin + max(HORIZONS))
    weather = lead_grids(leads_at_origin(leads, issued, known.days[origin]), grid.days)
    _check_weather(weather, test, grid.days, origin)
    train = build_samples(grid, grid.days.index(train_start), origin - 1, origin)
    predicted = fit_predict(
        train,
        test,
        recent_level(grid.prices),
        weather,
        {**MODEL_PARAMS, **(params or {})},
    )
    return pl.DataFrame(
        {
            "origin_date": [known.days[origin]] * len(predicted),
            "target_date": [grid.days[i] for i in test.target_day],
            "time_code": test.slot,
            "horizon_days": test.horizon,
            "forecast_price": predicted,
            "naive_price": test.naive,
            "avg4w_price": test.avg4w,
            "persistence_price": test.persistence,
        }
    )
