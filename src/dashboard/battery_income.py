"""What a battery would have earned in one area and fiscal year.

The rules are those of the JEPX analysis (docs/design/jepx-battery-value.md) and
so is the code: ``analysis.jepx.battery`` plans each day and settles it at the
real prices. What is here is the two simple expectations a plan can be made
from, and the sums the page shows. Free of Streamlit.
"""

from __future__ import annotations

import polars as pl

from analysis.jepx.battery import CEILING, PERSISTENCE, Battery, daily_earnings

AVG7D = "avg7d"
# How many days before the delivery day each expectation averages. All of them
# are known when bids close at 10:00 on the day before.
DAYS_AVERAGED = {AVG7D: 7, PERSISTENCE: 1}
LEAD_DAYS = max(DAYS_AVERAGED.values())
PLANS = (CEILING, *DAYS_AVERAGED)


def _recent_mean(slots: pl.DataFrame, days: int, name: str) -> pl.DataFrame:
    """Each slot's mean over the ``days`` before, where every one of them is known."""
    shifted = pl.concat(
        slots.select(pl.col("day").dt.offset_by(f"{lag}d"), "slot", "actual")
        for lag in range(1, days + 1)
    )
    known = pl.col("actual").count()
    return shifted.group_by("day", "slot").agg(
        pl.when(known == days).then(pl.col("actual").mean()).alias(name)
    )


def battery_income(
    prices: pl.DataFrame, fiscal_year: int, battery: Battery
) -> pl.DataFrame:
    """Yen per day of each plan, over the days that every plan can be made for.

    ``prices`` holds one area and starts ``LEAD_DAYS`` before the fiscal year, so
    that the year's first day has the days it looks back at.
    """
    slots = prices.select(day="delivery_date", slot="time_code", actual="area_price")
    expected = slots
    for name, days in DAYS_AVERAGED.items():
        expected = expected.join(
            _recent_mean(slots, days, name), on=["day", "slot"], how="left"
        )
    return (
        daily_earnings(expected, list(DAYS_AVERAGED), battery)
        .filter(pl.col("fy") == fiscal_year)
        .select("day", *PLANS)
    )


def monthly_income(income: pl.DataFrame) -> pl.DataFrame:
    """The mean per day of each month, so that a short month stays comparable."""
    return (
        income.group_by(pl.col("day").dt.truncate("1mo").alias("month"))
        .agg(pl.col(PLANS).mean(), pl.len().alias("day_count"))
        .sort("month")
    )


def mean_income(income: pl.DataFrame) -> dict[str, float]:
    """Each plan's mean yen per day over the whole period."""
    return income.select(pl.col(PLANS).mean()).row(0, named=True)


def ceiling_share(earned: float, ceiling: float) -> float | None:
    """``earned`` as a share of the ceiling; none when there was nothing to earn."""
    return earned / ceiling if ceiling > 0 else None
