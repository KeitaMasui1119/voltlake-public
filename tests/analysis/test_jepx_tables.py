"""Stage 1 and 2 of the JEPX analysis (docs/design/jepx-analysis.md)."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import polars as pl
import pytest
from _jepx_synthetic import prices, system_price

from analysis.jepx.areas import area_premium, border_splits, split_rate
from analysis.jepx.load import read_prices, system_prices
from analysis.jepx.periods import (
    fiscal_year_expr,
    last_complete_fiscal_year,
)
from analysis.jepx.shape import (
    monthly_daily_range,
    slot_medians_by_fiscal_year,
    slot_medians_by_season,
)


def test_fiscal_year_starts_in_april() -> None:
    frame = pl.DataFrame({"delivery_date": [date(2026, 3, 31), date(2026, 4, 1)]})

    assert frame.select(fiscal_year_expr()).to_series().to_list() == [2025, 2026]


@pytest.mark.parametrize(
    ("end", "expected"),
    [(date(2026, 3, 30), 2024), (date(2026, 3, 31), 2025), (date(2026, 12, 5), 2025)],
)
def test_last_complete_fiscal_year(end: date, expected: int) -> None:
    assert last_complete_fiscal_year(end) == expected


def test_read_prices_cuts_at_until(tmp_path: Path) -> None:
    path = tmp_path / "prices.parquet"
    prices(date(2025, 3, 30), date(2025, 4, 2)).write_parquet(path)

    frame = read_prices(path, until=date(2025, 3, 31))

    assert frame["delivery_date"].max() == date(2025, 3, 31)


def test_system_prices_has_one_row_per_day_and_slot() -> None:
    frame = system_prices(prices(date(2025, 3, 31), date(2025, 4, 1)))

    assert frame.height == 96
    assert frame.row(0) == (date(2025, 3, 31), 1, system_price(date(2025, 3, 31), 1))


def test_slot_medians_by_fiscal_year_splits_at_april() -> None:
    system = system_prices(prices(date(2025, 3, 31), date(2025, 4, 1)))

    medians = slot_medians_by_fiscal_year(system)

    first = medians.filter((pl.col("fy") == 2024) & (pl.col("time_code") == 1))
    assert first["price"].item() == system_price(date(2025, 3, 31), 1)
    assert medians["fy"].unique().sort().to_list() == [2024, 2025]


def test_slot_medians_by_season_keeps_only_the_named_years() -> None:
    system = system_prices(prices(date(2025, 3, 31), date(2025, 4, 1)))

    medians = slot_medians_by_season(system, 2025, 2025)

    assert medians["season"].unique().to_list() == ["spring"]


def test_monthly_daily_range_is_the_median_of_max_minus_min() -> None:
    system = pl.DataFrame(
        {
            "delivery_date": [date(2025, 5, 1)] * 2 + [date(2025, 5, 2)] * 2,
            "time_code": [1, 2, 1, 2],
            "system_price": [1.0, 4.0, 1.0, 6.0],
        }
    )

    monthly = monthly_daily_range(system)

    assert monthly.row(0, named=True) == {
        "month": date(2025, 5, 1),
        "range": 4.0,
        "days": 2,
    }


def test_a_split_needs_a_difference_above_half_a_sen() -> None:
    frame = pl.DataFrame(
        {
            "delivery_date": [date(2025, 5, 1)] * 4,
            "time_code": [1, 1, 2, 2],
            "area_name": ["hokkaido", "tohoku"] * 2,
            "system_price": [10.0] * 4,
            "area_price": [10.0, 10.004, 10.0, 10.01],
        }
    )

    splits = border_splits(frame).sort("time_code")

    assert splits["border"].unique().to_list() == ["hokkaido-tohoku"]
    assert splits["split"].to_list() == [False, True]


def test_split_rate_and_area_premium_on_synthetic_rows() -> None:
    frame = prices(date(2025, 4, 1), date(2025, 4, 2))

    rates = split_rate(border_splits(frame), ["border", "fy"])
    premium = area_premium(frame, 2025, 2025)

    by_border = dict(zip(rates["border"], rates["rate"], strict=True))
    assert by_border["tohoku-tokyo"] == 0.5
    assert by_border["chugoku-kyushu"] == 0.0
    by_area = dict(zip(premium["area_name"], premium["premium"], strict=True))
    assert by_area["tokyo"] == pytest.approx(0.5)
    assert by_area["kansai"] == 0.0
    assert premium["area_name"][-1] == "tokyo"
