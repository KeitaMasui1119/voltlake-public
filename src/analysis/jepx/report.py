"""Turn the exported prices into the charts and the tables behind the README."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import polars as pl

from analysis.jepx import plots
from analysis.jepx.areas import area_premium, border_splits, split_rate
from analysis.jepx.forecast import (
    backtest,
    error_table,
    is_special_day,
    price_grid,
)
from analysis.jepx.load import system_prices
from analysis.jepx.periods import (
    as_date,
    fiscal_year_expr,
    last_complete_fiscal_year,
)
from analysis.jepx.shape import (
    monthly_daily_range,
    slot_medians_by_fiscal_year,
    slot_medians_by_season,
)

CHARTS = (
    "1_heatmap.png",
    "2_season.png",
    "3_daily_range.png",
    "4_split_by_year.png",
    "5_split_by_slot.png",
    "6_area_premium.png",
    "7_horizon.png",
    "8_week.png",
)
# "Recent" in stages 1 and 2: the last three complete fiscal years.
RECENT_YEARS = 3
# Months with fewer days are partial and left out of the monthly chart.
MIN_DAYS_IN_MONTH = 20


def _format(title: str, table: pl.DataFrame) -> str:
    with pl.Config(tbl_rows=60, tbl_cols=20, tbl_width_chars=200, float_precision=2):
        return f"## {title}\n{table}"


def _price_shape(system: pl.DataFrame, complete: int, out_dir: Path) -> list[str]:
    first = complete - RECENT_YEARS + 1
    years = f"FY{first}〜FY{complete}"
    by_year = slot_medians_by_fiscal_year(system).filter(pl.col("fy") <= complete)
    seasons = slot_medians_by_season(system, first, complete)
    monthly = monthly_daily_range(system).filter(pl.col("days") >= MIN_DAYS_IN_MONTH)
    plots.plot_price_heatmap(by_year, out_dir / CHARTS[0])
    plots.plot_seasons(seasons, years, out_dir / CHARTS[1])
    plots.plot_daily_range(monthly, out_dir / CHARTS[2])
    yearly = (
        system.group_by("delivery_date")
        .agg(
            (pl.col("system_price").max() - pl.col("system_price").min()).alias("range")
        )
        .group_by(fiscal_year_expr())
        .agg(pl.col("range").median())
        .sort("fy")
    )
    return [_format("daily range, median by fiscal year", yearly)]


def _area_splits(prices: pl.DataFrame, complete: int, out_dir: Path) -> list[str]:
    first = complete - RECENT_YEARS + 1
    years = f"FY{first}〜FY{complete}"
    splits = border_splits(prices).filter(pl.col("fy") <= complete)
    by_year = split_rate(splits, ["border", "fy"])
    recent = splits.filter(pl.col("fy") >= first)
    by_slot = split_rate(recent, ["border", "time_code"])
    premium = area_premium(prices, first, complete)
    plots.plot_split_by_year(by_year, out_dir / CHARTS[3])
    plots.plot_split_by_slot(by_slot, years, out_dir / CHARTS[4])
    plots.plot_area_premium(premium, years, out_dir / CHARTS[5])
    return [
        _format(
            f"split rate and mean difference, {years}", split_rate(recent, ["border"])
        ),
        _format(f"area premium, {years}", premium),
    ]


def _forecast(predictions: pl.DataFrame, out_dir: Path) -> list[str]:
    first = as_date(predictions["day"].min())
    last = as_date(predictions["day"].max())
    by_horizon = error_table(predictions, "h")
    plots.plot_horizon_error(by_horizon, f"{first}〜{last}", out_dir / CHARTS[6])
    origin = last - timedelta(days=7)
    week = predictions.filter(
        (pl.col("day") > origin)
        & (pl.col("h") == (pl.col("day") - pl.lit(origin)).dt.total_days())
    )
    plots.plot_week(week, origin, out_dir / CHARTS[7])
    overall = error_table(predictions.with_columns(pl.lit("all").alias("set")), "set")
    special = [day for day in predictions["day"].unique() if is_special_day(day)]
    kinds = predictions.with_columns(
        pl.when(pl.col("day").is_in(special))
        .then(pl.lit("holiday, new year or Obon"))
        .otherwise(pl.lit("other"))
        .alias("kind")
    )
    return [
        _format(f"forecast error, {first} to {last}", overall),
        _format("by fiscal year", error_table(predictions, "fy")),
        _format("by horizon", by_horizon),
        _format("by kind of day", error_table(kinds, "kind")),
        _format("by slot", error_table(predictions, "slot")),
    ]


def run_report(
    prices: pl.DataFrame,
    out_dir: Path,
    first_test_year: int = 2023,
    train_start: date = date(2016, 4, 1),
    params: Mapping[str, Any] | None = None,
) -> str:
    """Write every chart into ``out_dir`` and return the tables as text."""
    system = system_prices(prices)
    end = as_date(system["delivery_date"].max())
    complete = last_complete_fiscal_year(end)
    predictions = backtest(price_grid(system), first_test_year, train_start, params)
    with plots.style():
        sections = [
            f"data through {end}",
            *_price_shape(system, complete, out_dir),
            *_area_splits(prices, complete, out_dir),
            *_forecast(predictions, out_dir),
        ]
    return "\n\n".join(sections)
