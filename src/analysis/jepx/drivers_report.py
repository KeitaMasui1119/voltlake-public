"""Write the stage 3 charts and return its tables as text."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import polars as pl

from analysis.jepx import plots
from analysis.jepx.drivers import (
    driver_correlations,
    explain_price,
    join_drivers,
    midday_floor_by_solar_share,
    net_load_quintiles,
    with_levels,
)
from analysis.jepx.periods import as_date
from analysis.jepx.weather import slot_weather, with_weather

CHARTS = ("9_net_load.png", "10_solar_floor.png")
# Fitted before this day, tested from it (docs/design/jepx-price-drivers.md).
DEFAULT_SPLIT = date(2025, 12, 1)


def _format(title: str, table: pl.DataFrame) -> str:
    with pl.Config(tbl_rows=60, tbl_cols=20, tbl_width_chars=200, float_precision=3):
        return f"## {title}\n{table}"


def run_drivers(
    prices: pl.DataFrame,
    supply: pl.DataFrame,
    out_dir: Path,
    split: date = DEFAULT_SPLIT,
    weather: pl.DataFrame | None = None,
) -> str:
    """Join prices to supply, write two charts into ``out_dir``, return tables."""
    joined, unmatched = join_drivers(prices, supply)
    first = as_date(joined["day"].min())
    last = as_date(joined["day"].max())
    period = f"{first}〜{last}"
    leveled = with_levels(joined)
    quintiles = net_load_quintiles(leveled)
    midday = midday_floor_by_solar_share(joined)
    scored = (
        with_weather(leveled, slot_weather(weather)) if weather is not None else leveled
    )
    with plots.style():
        plots.plot_net_load_quintiles(quintiles, period, out_dir / CHARTS[0])
        plots.plot_solar_floor(midday, period, out_dir / CHARTS[1])
    return "\n\n".join(
        [
            f"joined {joined.height} rows, {period}; "
            f"{unmatched} supply rows left out (no price or a missing figure)",
            _format(
                "correlation of the price with each driver", driver_correlations(joined)
            ),
            _format(
                "price by fifth of net load (vs_level = price minus the level)",
                quintiles,
            ),
            _format("midday floor rate by solar share of demand", midday),
            _format(
                f"mean absolute error, fitted before {split}",
                explain_price(scored, split),
            ),
        ]
    )
