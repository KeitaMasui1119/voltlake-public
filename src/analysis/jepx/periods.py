"""Calendar helpers shared by the analysis modules."""

from __future__ import annotations

from datetime import date

import polars as pl

APRIL = 4
# Half-hour delivery slots in a day.
SLOTS = 48


def fiscal_year_expr(column: str = "delivery_date") -> pl.Expr:
    """The Japanese fiscal year (April start) of a date column, as ``fy``."""
    day = pl.col(column)
    return (day.dt.year() - (day.dt.month() < APRIL).cast(pl.Int32)).alias("fy")


def season_expr(column: str = "delivery_date") -> pl.Expr:
    month = pl.col(column).dt.month()
    return (
        pl.when(month.is_in([3, 4, 5]))
        .then(pl.lit("spring"))
        .when(month.is_in([6, 7, 8, 9]))
        .then(pl.lit("summer"))
        .when(month.is_in([10, 11]))
        .then(pl.lit("autumn"))
        .otherwise(pl.lit("winter"))
        .alias("season")
    )


def last_complete_fiscal_year(end: date) -> int:
    """The latest fiscal year whose 31 March is not after ``end``."""
    current = end.year if end.month >= APRIL else end.year - 1
    return current if end >= date(current + 1, 3, 31) else current - 1


def as_date(value: object) -> date:
    """Narrow a Polars scalar (a column's min or max) to a date."""
    if not isinstance(value, date):
        raise TypeError(f"expected a date, got {value!r}")
    return value
