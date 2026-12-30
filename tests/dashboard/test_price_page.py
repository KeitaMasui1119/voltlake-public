"""The battery tab of the price page, rendered headless with its reads replaced."""

from __future__ import annotations

from datetime import date

import polars as pl
import pytest
from streamlit.testing.v1 import AppTest

from dashboard import price_page

INCOME = pl.DataFrame(
    {
        "day": [date(2025, 4, 1), date(2025, 4, 2)],
        "ceiling": [9_000.0, 11_000.0],
        "avg7d": [7_000.0, 8_000.0],
        "persistence": [6_000.0, 6_000.0],
    }
)


def _run_page(monkeypatch: pytest.MonkeyPatch, income: pl.DataFrame) -> AppTest:
    nothing = pl.DataFrame()
    monkeypatch.setattr(price_page, "load_areas", lambda: ["kyushu", "tokyo"])
    monkeypatch.setattr(price_page, "load_fiscal_years", lambda: [2026, 2025])
    for loader in (
        "load_price_heatmap",
        "load_split_rate_matrix",
        "load_intraday_profile",
        "load_monthly_prices",
        "load_price_events",
    ):
        monkeypatch.setattr(price_page, loader, lambda *_: nothing)
    monkeypatch.setattr(price_page, "load_battery_income", lambda *_: income)

    def script() -> None:
        from dashboard import price_page

        price_page.render()

    return AppTest.from_function(script, default_timeout=30).run()


def test_the_battery_tab_shows_each_plan_against_the_ceiling(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    page = _run_page(monkeypatch, INCOME)

    assert not page.exception
    assert [(m.value, m.delta) for m in page.metric] == [
        ("10,000 円/日", ""),
        ("7,500 円/日", "上限の 75%"),
        ("6,000 円/日", "上限の 60%"),
    ]
    # What was assumed and which days were counted belong on the screen.
    caption = " ".join(element.value for element in page.caption)
    for part in ("2 時間", "85%", "0.03 円", "2025-04-01〜2025-04-02", "2 日"):
        assert part in caption


def test_the_battery_tab_opens_on_tokyo_and_the_newest_year(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    page = _run_page(monkeypatch, INCOME)

    assert page.selectbox(key="battery_area").value == "tokyo"
    assert page.selectbox(key="battery_year").value == 2026


def test_the_battery_tab_says_so_when_there_is_no_data(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    page = _run_page(monkeypatch, INCOME.clear())

    assert not page.exception
    assert not page.metric
    assert len(page.info) == 6
