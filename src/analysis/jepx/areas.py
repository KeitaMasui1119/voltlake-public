"""Stage 2: where and when neighbouring areas clear at different prices."""

from __future__ import annotations

import polars as pl

from analysis.jepx.periods import fiscal_year_expr

# North to south.
BORDERS = (
    ("hokkaido", "tohoku"),
    ("tohoku", "tokyo"),
    ("tokyo", "chubu"),
    ("chubu", "hokuriku"),
    ("chubu", "kansai"),
    ("hokuriku", "kansai"),
    ("kansai", "chugoku"),
    ("kansai", "shikoku"),
    ("chugoku", "shikoku"),
    ("chugoku", "kyushu"),
)
# Prices are quoted in sen (0.01 yen); anything above half of one is a split.
SPLIT_THRESHOLD = 0.005


def border_splits(prices: pl.DataFrame) -> pl.DataFrame:
    """One row per border, day and slot where both areas have a price."""
    wide = prices.pivot(
        on="area_name", index=["delivery_date", "time_code"], values="area_price"
    ).with_columns(fiscal_year_expr())
    frames = []
    for first, second in BORDERS:
        if first not in wide.columns or second not in wide.columns:
            continue
        difference = pl.col(first) - pl.col(second)
        frames.append(
            wide.filter(
                pl.col(first).is_not_null() & pl.col(second).is_not_null()
            ).select(
                "fy",
                "time_code",
                pl.lit(f"{first}-{second}").alias("border"),
                difference.alias("difference"),
                (difference.abs() > SPLIT_THRESHOLD).alias("split"),
            )
        )
    return pl.concat(frames)


def split_rate(splits: pl.DataFrame, by: list[str]) -> pl.DataFrame:
    return (
        splits.group_by(by)
        .agg(pl.col("split").mean().alias("rate"), pl.col("difference").mean())
        .sort(by)
    )


def area_premium(prices: pl.DataFrame, first_fy: int, last_fy: int) -> pl.DataFrame:
    """Area price minus system price: the mean of each year's mean, cheapest first."""
    yearly = (
        prices.with_columns(fiscal_year_expr())
        .filter(pl.col("fy").is_between(first_fy, last_fy))
        .group_by("area_name", "fy")
        .agg((pl.col("area_price") - pl.col("system_price")).mean().alias("premium"))
    )
    return (
        yearly.group_by("area_name")
        .agg(pl.col("premium").mean())
        .sort("premium", "area_name")
    )
