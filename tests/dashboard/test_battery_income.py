"""The battery tab's numbers: which days count and what each plan earns."""

from __future__ import annotations

from collections.abc import Callable
from datetime import date, timedelta

import numpy as np
import polars as pl
import pytest

from analysis.jepx.battery import Battery, past_earnings
from dashboard.battery_income import (
    AVG7D,
    CEILING,
    LEAD_DAYS,
    PERSISTENCE,
    battery_income,
    ceiling_share,
    mean_income,
    monthly_income,
)

SLOTS = 48
APRIL_1 = date(2025, 4, 1)
FREE = Battery(hours=1, efficiency=1.0, fee=0.0)


def _prices(first: date, days: int, price: Callable[[int, int], float]) -> pl.DataFrame:
    """``price(day index, time code)`` for every slot of ``days`` days."""
    keys = [(d, code) for d in range(days) for code in range(1, SLOTS + 1)]
    return pl.DataFrame(
        {
            "delivery_date": [first + timedelta(days=d) for d, _ in keys],
            "time_code": [code for _, code in keys],
            "area_price": [float(price(d, code)) for d, code in keys],
        }
    )


def _one_cheap_hour(code: int, cheap_from: int) -> float:
    """10 yen in one hour, 30 yen in the evening's last hour, 20 yen otherwise."""
    if cheap_from <= code < cheap_from + 2:
        return 10.0
    return 30.0 if code >= SLOTS - 1 else 20.0


def test_each_plan_uses_only_the_days_before() -> None:
    # Arrange: the cheap hour is at slot 11 for a week, then moves to slot 21.
    first = APRIL_1 - timedelta(days=LEAD_DAYS)
    prices = _prices(
        first, LEAD_DAYS + 2, lambda d, code: _one_cheap_hour(code, 11 + 10 * (d >= 7))
    )

    # Act
    income = battery_income(prices, 2025, FREE)

    # Assert: 1,000 kWh over the 20 yen between the cheap and the dear hour.
    assert income["day"].to_list() == [APRIL_1, APRIL_1 + timedelta(days=1)]
    assert income[CEILING].to_list() == pytest.approx([20_000, 20_000])
    # The first day both plans still buy at the old hour, now 20 yen. The next
    # day yesterday shows the new hour; six of the seven days still say the old.
    assert income[PERSISTENCE].to_list() == pytest.approx([10_000, 20_000])
    assert income[AVG7D].to_list() == pytest.approx([10_000, 10_000])


def test_the_ceiling_and_yesterdays_prices_match_the_analysis() -> None:
    # Arrange
    days = LEAD_DAYS + 20
    yen = np.random.default_rng(0).uniform(0.01, 40, (days, SLOTS)).round(2)
    prices = _prices(
        APRIL_1 - timedelta(days=LEAD_DAYS), days, lambda d, code: yen[d, code - 1]
    )

    # Act
    income = battery_income(prices, 2025, Battery())

    # Assert
    tokyo = prices.with_columns(pl.lit("tokyo").alias("area_name"))
    expected = past_earnings(tokyo, APRIL_1, Battery())
    assert income.height == 20
    assert income["day"].to_list() == expected["day"].to_list()
    assert income[CEILING].to_list() == pytest.approx(expected[CEILING].to_list())
    assert income[PERSISTENCE].to_list() == pytest.approx(
        expected[PERSISTENCE].to_list()
    )


def test_a_day_counts_only_when_all_seven_days_before_are_known() -> None:
    # Arrange: 3 April is missing and one price of 14 April is empty.
    first = APRIL_1 - timedelta(days=LEAD_DAYS)
    missing, holed = date(2025, 4, 3), date(2025, 4, 14)
    prices = (
        _prices(first, LEAD_DAYS + 16, lambda _, code: _one_cheap_hour(code, 11))
        .filter(pl.col("delivery_date") != missing)
        .with_columns(
            pl.when((pl.col("delivery_date") == holed) & (pl.col("time_code") == 5))
            .then(None)
            .otherwise("area_price")
            .alias("area_price")
        )
    )

    # Act
    income = battery_income(prices, 2025, FREE)

    # Assert: the 4th to the 10th look back at the 3rd, the 15th on at the 14th.
    assert [day.day for day in income["day"]] == [1, 2, 11, 12, 13]


def test_only_the_chosen_fiscal_year_is_counted() -> None:
    prices = _prices(date(2025, 3, 20), 20, lambda _, code: _one_cheap_hour(code, 11))

    assert battery_income(prices, 2024, FREE)["day"].max() == date(2025, 3, 31)
    assert battery_income(prices, 2025, FREE)["day"].min() == APRIL_1


def test_no_prices_give_no_days() -> None:
    empty = _prices(APRIL_1, 1, lambda *_: 1.0).clear()

    income = battery_income(empty, 2025, FREE)

    assert income.is_empty()
    assert monthly_income(income).is_empty()


def test_months_are_means_per_day_so_a_short_month_stays_comparable() -> None:
    # Arrange
    income = pl.DataFrame(
        {
            "day": [date(2025, 4, 29), date(2025, 4, 30), date(2025, 5, 1)],
            CEILING: [100.0, 300.0, 500.0],
            AVG7D: [80.0, 100.0, -50.0],
            PERSISTENCE: [0.0, 50.0, 400.0],
        }
    )

    # Act
    months = monthly_income(income)

    # Assert
    assert months.to_dicts() == [
        {
            "month": date(2025, 4, 1),
            CEILING: 200.0,
            AVG7D: 90.0,
            PERSISTENCE: 25.0,
            "day_count": 2,
        },
        {
            "month": date(2025, 5, 1),
            CEILING: 500.0,
            AVG7D: -50.0,
            PERSISTENCE: 400.0,
            "day_count": 1,
        },
    ]
    assert mean_income(income)[CEILING] == 300.0


@pytest.mark.parametrize(
    ("earned", "ceiling", "expected"),
    [
        pytest.param(59.0, 100.0, 0.59, id="a-share"),
        pytest.param(-5.0, 100.0, -0.05, id="a-loss"),
        pytest.param(0.0, 0.0, None, id="nothing-to-earn"),
    ],
)
def test_the_share_needs_a_ceiling(
    earned: float, ceiling: float, expected: float | None
) -> None:
    assert ceiling_share(earned, ceiling) == expected
