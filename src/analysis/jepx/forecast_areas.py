"""Stage 6: the stage 4b forecast for the nine area prices, and a P10-P90 band.

Nothing of the stage 4b model is tuned here: the same features, settings, years
and information set (what was known by 00:00 JST of the origin day). See
docs/design/jepx-forecast-area-bands.md, whose rules were fixed before the
results.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl

from analysis.jepx.forecast import (
    HISTORY_DAYS,
    PRICE_FLOOR,
    SLOTS,
    price_grid,
)
from analysis.jepx.forecast_weather import (
    CANDIDATE,
    FIRST_TEST_YEAR,
    TRAIN_START,
    compare,
    quantile_column,
    recent_level,
)
from analysis.jepx.load import system_prices
from analysis.jepx.weather_leads import lead_grids

SYSTEM = "system"
SERIES = (
    SYSTEM,
    "hokkaido",
    "tohoku",
    "tokyo",
    "chubu",
    "hokuriku",
    "kansai",
    "chugoku",
    "shikoku",
    "kyushu",
)
# Hokkaido's market was suspended after the earthquake, 2018-09-07 to 09-26.
TRAIN_STARTS = {"hokkaido": date(2018, 11, 1)}
LOW, HIGH = 0.1, 0.9
BAND_SHARE = HIGH - LOW
SIMPLE_BAND_DAYS = 28
KNOWN_DAYS = 56
MIN_KNOWN_DAYS = 28
SYSTEM_PLUS_GAP = "system_plus_gap"
# Kept unseen to judge the finished forecast; the design's results stop before it.
RESERVED_FROM = date(2026, 12, 6)


def series_prices(prices: pl.DataFrame, series: str) -> pl.DataFrame:
    """One series' slots, in the ``system_price`` column the model reads."""
    if series == SYSTEM:
        return system_prices(prices)
    return (
        prices.filter(pl.col("area_name") == series)
        .select("delivery_date", "time_code", system_price="area_price")
        .sort("delivery_date", "time_code")
    )


def simple_band(prices: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """Per origin day and slot, the P10 and P90 of the 28 days through it."""
    low = np.full(prices.shape, np.nan)
    high = np.full(prices.shape, np.nan)
    windows = np.lib.stride_tricks.sliding_window_view(prices, SIMPLE_BAND_DAYS, axis=0)
    first = SIMPLE_BAND_DAYS - 1
    low[first:], high[first:] = np.quantile(windows, [LOW, HIGH], axis=-1)
    return low, high


def score_series(
    prices: pl.DataFrame,
    leads: pl.DataFrame,
    series: str,
    first_test_year: int = FIRST_TEST_YEAR,
    train_start: date | None = None,
    params: Mapping[str, Any] | None = None,
) -> pl.DataFrame:
    """Every method and both bands of one series, a row per target slot and lead."""
    start = train_start or TRAIN_STARTS.get(series, TRAIN_START)
    grid = price_grid(
        series_prices(prices, series).filter(
            pl.col("delivery_date") >= start - timedelta(days=HISTORY_DAYS)
        )
    )
    scored = compare(
        grid,
        lead_grids(leads, grid.days),
        first_test_year,
        start,
        params,
        quantiles=(LOW, HIGH),
    )
    index = {day: i for i, day in enumerate(grid.days)}
    target = np.array([index[day] for day in scored["day"]])
    origin, slot = target - scored["h"].to_numpy(), scored["slot"].to_numpy() - 1
    simple_low, simple_high = simple_band(grid.prices)
    edges = [pl.col(quantile_column(quantile)) for quantile in (LOW, HIGH)]
    return scored.with_columns(
        pl.min_horizontal(edges).alias("low"),
        pl.max_horizontal(edges).alias("high"),
        pl.Series("level", recent_level(grid.prices)[origin]),
        pl.Series("simple_low", simple_low[origin, slot]),
        pl.Series("simple_high", simple_high[origin, slot]),
    ).drop(quantile_column(LOW), quantile_column(HIGH))


def system_plus_gap(area: pl.DataFrame, system: pl.DataFrame) -> pl.DataFrame:
    """Add the system forecast plus the area's usual gap to the system price.

    The gap is the four same weekdays' mean, which both frames already hold.
    """
    keys = ["day", "h", "slot"]
    whole = system.select(*keys, "avg4w", CANDIDATE)
    joined = area.join(
        whole,
        on=keys,
        how="left",
        suffix="_system",
        validate="1:1",
        maintain_order="left",
    )
    gap = pl.col("avg4w") - pl.col("avg4w_system")
    return joined.with_columns(
        pl.max_horizontal(pl.col(f"{CANDIDATE}_system") + gap, PRICE_FLOOR).alias(
            SYSTEM_PLUS_GAP
        )
    ).drop("avg4w_system", f"{CANDIDATE}_system")


def _shifts(misses: np.ndarray, horizon: int) -> np.ndarray:
    """Per target day, how far to move the edges, in units of the level.

    ``misses`` is shaped (consecutive target days, slots). Known at the origin
    are the days through it, ``horizon`` before the target.
    """
    shifts = np.zeros(len(misses))
    for target in range(len(misses)):
        # The scored days before the origin's end; none for the first targets.
        end = max(0, target - horizon + 1)
        known = misses[max(0, end - KNOWN_DAYS) : end]
        if len(known) >= MIN_KNOWN_DAYS:
            shifts[target] = np.quantile(known, BAND_SHARE)
    return shifts


def adjusted_band(frame: pl.DataFrame) -> pl.DataFrame:
    """Move the band's edges by what it recently missed the price by.

    A miss is how far the price was outside the nearer edge, negative inside, so
    a band that was too wide gets narrower.
    """
    parts = []
    for horizon in sorted(frame["h"].unique()):
        part = frame.filter(pl.col("h") == horizon).sort("day", "slot")
        days = part["day"].unique(maintain_order=True)
        if part.height != len(days) * SLOTS or (
            (days[-1] - days[0]).days + 1 != len(days)
        ):
            raise ValueError("the scored days must be whole and consecutive")
        actual, low, high, level = (
            part[name].to_numpy() for name in ("actual", "low", "high", "level")
        )
        misses = np.maximum(low - actual, actual - high) / level
        move = np.repeat(_shifts(misses.reshape(-1, SLOTS), horizon), SLOTS) * level
        edges = np.maximum(np.sort([low - move, high + move], axis=0), PRICE_FLOOR)
        parts.append(
            part.with_columns(
                pl.Series("adjusted_low", edges[0]),
                pl.Series("adjusted_high", edges[1]),
            )
        )
    return pl.concat(parts)


def _quantile_loss(quantile: float, forecast: str) -> pl.Expr:
    short = pl.col("actual") - pl.col(forecast)
    return pl.max_horizontal(quantile * short, (quantile - 1) * short)


def band_table(
    frame: pl.DataFrame, by: Sequence[str], bands: Mapping[str, tuple[str, str]]
) -> pl.DataFrame:
    """Per band: the share of slots inside, the mean width and the quantile loss."""
    tables = []
    for name, (low, high) in bands.items():
        inside = pl.col("actual").is_between(pl.col(low), pl.col(high))
        loss = (_quantile_loss(LOW, low) + _quantile_loss(HIGH, high)) / 2
        tables.append(
            frame.group_by(by)
            .agg(
                inside.mean().alias("coverage"),
                (pl.col(high) - pl.col(low)).mean().alias("width"),
                loss.mean().alias("loss"),
            )
            .with_columns(pl.lit(name).alias("band"))
        )
    return pl.concat(tables).select(*by, "band", "coverage", "width", "loss").sort(by)


def refuse_reserved_days(until: date, *, allowed: bool) -> None:
    """Scoring the days kept for the final judgement has to be asked for."""
    if until >= RESERVED_FROM and not allowed:
        raise ValueError(
            f"{RESERVED_FROM} and later is kept for judging the finished forecast; "
            "pass --score-reserved-days to use it"
        )


def _path(folder: Path, series: str, until: date) -> Path:
    return folder / f"{series}_{until}.parquet"


def write_series(frame: pl.DataFrame, folder: Path, series: str, until: date) -> Path:
    """Save one series' scores under the day the prices were cut after."""
    last = frame["day"].max()
    if last != until:
        raise ValueError(f"{series} ends on {last}, not on {until}")
    folder.mkdir(parents=True, exist_ok=True)
    path = _path(folder, series, until)
    frame.write_parquet(path)
    return path


def read_series(
    folder: Path, names: Sequence[str], until: date
) -> dict[str, pl.DataFrame]:
    missing = [name for name in names if not _path(folder, name, until).exists()]
    if missing:
        raise FileNotFoundError(
            f"no scores through {until} for {', '.join(missing)}; run backtest-areas"
        )
    return {name: pl.read_parquet(_path(folder, name, until)) for name in names}
