"""Small synthetic JEPX gold rows for the analysis tests. No real prices."""

from __future__ import annotations

import math
from collections.abc import Mapping
from datetime import date, timedelta
from pathlib import Path

import numpy as np
import polars as pl

from analysis.jepx.models_backtest import BASELINE, PROPHET, RUNS, write_run
from analysis.jepx.short_windows import SAVED

# Days in a year of save_runs().
YEAR_DAYS = 63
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


def save_runs(folder: Path, until: date, sizes: Mapping[str, float]) -> None:
    """Three made-up years of every run of stages 8 and 10, off by the given sizes."""
    first = until - timedelta(days=3 * YEAR_DAYS - 1)
    index = np.arange(3 * YEAR_DAYS * 7 * 48)
    rows = pl.DataFrame(
        {
            "fy": (2023 + index // (YEAR_DAYS * 7 * 48)).astype(np.int32),
            "day": [first + timedelta(days=int(i)) for i in index // (7 * 48)],
            "h": index // 48 % 7 + 1,
            "slot": index % 48 + 1,
            "actual": 10.0 + index % 5,
        }
    )
    judged = rows.filter(pl.col("fy") >= 2024)
    for name in (*RUNS, *SAVED):
        size = sizes.get(name, 4.0)
        if name == BASELINE:
            columns = ("naive", "avg4w", "avg7d", "persistence", "current")
            frame = judged.with_columns(
                *((pl.col("actual") + 3.0).alias(other) for other in columns),
                (pl.col("actual") + 2.0).alias("scaled_weather"),
            )
        else:
            kept = judged if name == PROPHET else rows
            kept = kept.filter(pl.col("h") == 1) if name in SAVED else kept
            frame = kept.with_columns((pl.col("actual") + size).alias("forecast"))
        write_run(frame, {}, folder, name, until)
