"""Small synthetic JEPX gold rows for the analysis tests. No real prices."""

from __future__ import annotations

import math
from datetime import date, timedelta

import polars as pl

AREAS = (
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


def system_price(day: date, time_code: int) -> float:
    weekly = 2.0 if day.weekday() < 5 else 0.0
    daily = 3.0 * math.sin(time_code / 48 * 2 * math.pi)
    return round(12.0 + weekly + daily + (day.toordinal() % 11) * 0.1, 2)


def prices(first: date, last: date) -> pl.DataFrame:
    days = [first + timedelta(days=i) for i in range((last - first).days + 1)]
    rows = [(day, code) for day in days for code in range(1, 49)]
    base = pl.DataFrame(
        {
            "delivery_date": [day for day, _ in rows],
            "time_code": [code for _, code in rows],
            "system_price": [system_price(day, code) for day, code in rows],
        }
    )
    # Tokyo sits one yen above the system price in every other slot, so that
    # borders with Tokyo split half the time and the others never do.
    return pl.concat(
        base.with_columns(
            pl.lit(area).alias("area_name"),
            (
                pl.col("system_price")
                + pl.when((area == "tokyo") & (pl.col("time_code") % 2 == 0))
                .then(1.0)
                .otherwise(0.0)
            ).alias("area_price"),
        )
        for area in AREAS
    )
