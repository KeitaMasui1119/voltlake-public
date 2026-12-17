"""Stage 1: the shape of the system price over the day, the season and the years."""

from __future__ import annotations

import polars as pl

from analysis.jepx.periods import fiscal_year_expr, season_expr


def slot_medians_by_fiscal_year(system: pl.DataFrame) -> pl.DataFrame:
    return (
        system.with_columns(fiscal_year_expr())
        .group_by("fy", "time_code")
        .agg(pl.col("system_price").median().alias("price"))
        .sort("fy", "time_code")
    )


def slot_medians_by_season(
    system: pl.DataFrame, first_fy: int, last_fy: int
) -> pl.DataFrame:
    return (
        system.with_columns(fiscal_year_expr(), season_expr())
        .filter(pl.col("fy").is_between(first_fy, last_fy))
        .group_by("season", "time_code")
        .agg(pl.col("system_price").median().alias("price"))
        .sort("season", "time_code")
    )


def monthly_daily_range(system: pl.DataFrame) -> pl.DataFrame:
    """Per month, the median over its days of (highest - lowest slot price)."""
    price = pl.col("system_price")
    daily = system.group_by("delivery_date").agg(
        (price.max() - price.min()).alias("range")
    )
    return (
        daily.group_by(pl.col("delivery_date").dt.month_start().alias("month"))
        .agg(pl.col("range").median(), pl.len().alias("days"))
        .sort("month")
    )
