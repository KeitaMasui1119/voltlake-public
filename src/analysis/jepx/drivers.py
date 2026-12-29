"""Stage 3: what moves the area price (docs/design/jepx-price-drivers.md).

Area prices are joined to the area's 30-minute demand and supply by source. The
tables here describe and score; they say nothing about cause, and an actual
demand or solar figure is not known when a forecast is made.
"""

from __future__ import annotations

from datetime import date
from itertools import pairwise

import numpy as np
import polars as pl
from sklearn.ensemble import HistGradientBoostingRegressor

from analysis.jepx.forecast import MODEL_PARAMS, PRICE_FLOOR
from analysis.jepx.weather import VARIABLES

KEYS = ["area_name", "day", "slot"]
# 10:00 to 13:59, the hours solar output is highest.
MIDDAY_SLOTS = range(20, 28)
SOLAR_SHARE_EDGES = (0.1, 0.2, 0.3, 0.4)
QUINTILES = 5
# "level" is the mean daily price of the 28 days that end 7 days before the day
# (known a week ahead). The price moved from about 14 yen in 2024-25 to 21-32 yen
# in 2026, and a tree cannot predict beyond the prices it was fitted on, so every
# model learns the price minus the level and the level is added back.
LEVEL_WINDOW = 28
LEVEL_LAG = 7
MODELS = (
    ("level_only", None),
    ("slot_weekday", ()),
    ("plus_demand", ("demand_mw",)),
    ("plus_solar_wind", ("demand_mw", "solar_mw", "wind_mw")),
    # Only scored when the rows carry weather (stage 3b): the weather observed,
    # and the weather forecast the day before, at one point per area.
    ("plus_obs_weather", tuple(f"obs_{name}" for name in VARIABLES)),
    ("plus_forecast_weather", tuple(f"fc_{name}" for name in VARIABLES)),
)


def join_drivers(
    prices: pl.DataFrame, supply: pl.DataFrame
) -> tuple[pl.DataFrame, int]:
    """Join area prices to supply rows; also return the supply rows left out.

    A row is left out when it has no price, or has no demand, solar or wind
    figure (a missing figure is not read as zero).
    """
    price_rows = prices.select(
        "area_name",
        pl.col("delivery_date").alias("day"),
        (pl.col("time_code") - 1).alias("slot"),
        pl.col("area_price").alias("price"),
    )
    supply_rows = supply.select(
        "area_name",
        pl.col("target_date").alias("day"),
        pl.col("slot_of_day").alias("slot"),
        "demand_mw",
        "solar_mw",
        "wind_mw",
    )
    joined = (
        supply_rows.join(price_rows, on=KEYS, how="inner")
        .drop_nulls(["demand_mw", "solar_mw", "wind_mw", "price"])
        .with_columns(
            (pl.col("demand_mw") - pl.col("solar_mw") - pl.col("wind_mw")).alias(
                "net_load"
            ),
            (pl.col("solar_mw") / pl.col("demand_mw")).alias("solar_share"),
            (pl.col("price") <= PRICE_FLOOR).alias("at_floor"),
        )
        .sort(KEYS)
    )
    return joined, supply_rows.height - joined.height


def driver_correlations(joined: pl.DataFrame) -> pl.DataFrame:
    """Pearson correlation of the price with each driver, per area."""
    return (
        joined.group_by("area_name")
        .agg(
            *(
                pl.corr("price", column).alias(column)
                for column in ("demand_mw", "net_load", "solar_share", "wind_mw")
            )
        )
        .sort("area_name")
    )


def net_load_quintiles(joined: pl.DataFrame) -> pl.DataFrame:
    """Price by fifth of net load, the fifths cut within each area.

    ``joined`` comes from ``with_levels``.
    """
    rank = pl.col("net_load").rank("ordinal").over("area_name")
    count = pl.len().over("area_name")
    quintile = (((rank - 1) * QUINTILES) // count + 1).cast(pl.Int64).alias("quintile")
    return (
        joined.with_columns(quintile)
        .group_by("area_name", "quintile")
        .agg(
            pl.col("price").median().alias("median"),
            pl.col("price").mean().alias("mean"),
            pl.col("vs_level").median().alias("median_vs_level"),
            pl.col("at_floor").mean().alias("floor_rate"),
            pl.len().alias("n"),
        )
        .sort("area_name", "quintile")
    )


def _solar_bin(edges: tuple[float, ...] = SOLAR_SHARE_EDGES) -> pl.Expr:
    share = pl.col("solar_share")
    bins = pl.when(share < edges[0]).then(pl.lit(f"<{edges[0]:.0%}"))
    for low, high in pairwise(edges):
        bins = bins.when(share < high).then(pl.lit(f"{low:.0%}-{high:.0%}"))
    return bins.otherwise(pl.lit(f">={edges[-1]:.0%}")).alias("solar_bin")


def midday_floor_by_solar_share(joined: pl.DataFrame) -> pl.DataFrame:
    """How often the midday price sits at the floor, by solar share of demand."""
    return (
        joined.filter(pl.col("slot").is_in(list(MIDDAY_SLOTS)))
        .with_columns(_solar_bin())
        .group_by("area_name", "solar_bin")
        .agg(pl.col("at_floor").mean().alias("floor_rate"), pl.len().alias("n"))
        .sort("area_name", "solar_bin")
    )


def model_features(frame: pl.DataFrame, extra: tuple[str, ...]) -> np.ndarray:
    columns = [
        pl.col("slot"),
        pl.col("day").dt.weekday().alias("weekday"),
        pl.col("day").dt.month().alias("month"),
        *(pl.col(name) for name in extra),
    ]
    return frame.select(columns).to_numpy().astype(float)


def _with_level(frame: pl.DataFrame) -> pl.DataFrame:
    daily = (
        frame.group_by("day")
        .agg(pl.col("price").mean().alias("daily"))
        .sort("day")
        .with_columns(
            pl.col("daily").rolling_mean(LEVEL_WINDOW).shift(LEVEL_LAG).alias("level")
        )
        .select("day", "level")
    )
    return frame.join(daily, on="day", how="left").drop_nulls("level")


def with_levels(joined: pl.DataFrame) -> pl.DataFrame:
    """Add ``level`` and ``vs_level`` (price minus level) per area.

    Days must be consecutive within an area. Rows without 28 days of history
    behind the lag are dropped.
    """
    frames = [
        _with_level(joined.filter(pl.col("area_name") == area))
        for area in joined["area_name"].unique().sort()
    ]
    return pl.concat(frames).with_columns(
        (pl.col("price") - pl.col("level")).alias("vs_level")
    )


def explain_price(leveled: pl.DataFrame, split: date) -> pl.DataFrame:
    """Score the models per area, fitted before ``split`` and tested from it.

    The weather models are scored only when ``leveled`` carries weather columns.

    ``leveled`` comes from ``with_levels``. The rows are cut by date, never
    mixed, so a test row's neighbours in time are not in the training set.
    """
    rows = []
    for area in leveled["area_name"].unique().sort():
        frame = leveled.filter(pl.col("area_name") == area)
        train = frame.filter(pl.col("day") < split)
        test = frame.filter(pl.col("day") >= split)
        for name, extra in MODELS:
            if extra is not None and not set(extra) <= set(frame.columns):
                continue
            if extra is None:
                predicted = np.zeros(test.height)
            else:
                model = HistGradientBoostingRegressor(**MODEL_PARAMS)
                model.fit(model_features(train, extra), train["vs_level"].to_numpy())
                predicted = model.predict(model_features(test, extra))
            error = np.abs(predicted - test["vs_level"].to_numpy())
            rows.append(
                {
                    "area_name": area,
                    "model": name,
                    "mae": float(error.mean()),
                    "n_test": test.height,
                }
            )
    return pl.DataFrame(rows)
