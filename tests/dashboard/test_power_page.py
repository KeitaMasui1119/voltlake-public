"""The power system page rendered headless, with its gold reads replaced.

``queries`` and ``charts`` are tested on their own; what is left is the glue:
the page must come up, and must say so rather than fail when an area or a year
has no data.
"""

from __future__ import annotations

from datetime import date

import polars as pl
import pytest
from streamlit.testing.v1 import AppTest

from dashboard import power_page

DAYS = [date(2026, 4, 1), date(2026, 4, 2)]

MARKET = pl.DataFrame(
    {
        "target_date": DAYS,
        "avg_price": [10.0, 12.0],
        "demand_gwh": [800.0, None],
        "renewable_pct": [20.0, None],
        "outage_mw": [30_000.0, 31_000.0],
    }
)
OUTAGE = pl.DataFrame(
    {
        "target_date": DAYS,
        "planned_outage_mw": [700.0, 700.0],
        "unplanned_outage_mw": [300.0, 300.0],
        "output_reduction_mw": [50.0, 50.0],
        "outage_mw": [1_050.0, 1_050.0],
        "unit_count": [3, 3],
    }
)
SHARES = pl.DataFrame(
    {
        "month": [DAYS[0]],
        "source": ["solar_mwh"],
        "generation_gwh": [1.0],
        "demand_pct": [25.0],
        "day_count": [2],
    }
)
ERRORS = pl.DataFrame(
    {
        "month": [DAYS[0]],
        "area_name": ["tokyo"],
        "mean_abs_error_pct": [3.0],
        "mean_error_pct": [1.0],
        "day_count": [2],
    }
)


def _run_page() -> AppTest:
    def script() -> None:
        from dashboard import power_page

        power_page.render()

    return AppTest.from_function(script, default_timeout=30).run()


def _replace_reads(monkeypatch: pytest.MonkeyPatch, *, empty: bool) -> None:
    def frame(source: pl.DataFrame) -> pl.DataFrame:
        return source.clear() if empty else source

    monkeypatch.setattr(
        power_page, "load_choices", lambda: (["chubu", "tokyo"], [2027, 2026], 2026)
    )
    monkeypatch.setattr(power_page, "load_market_days", lambda *_: frame(MARKET))
    monkeypatch.setattr(power_page, "load_outage_days", lambda *_: frame(OUTAGE))
    monkeypatch.setattr(power_page, "load_source_shares", lambda *_: frame(SHARES))
    monkeypatch.setattr(power_page, "load_forecast_errors", lambda: frame(ERRORS))


def test_page_opens_on_tokyo_and_the_latest_priced_year(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Arrange
    _replace_reads(monkeypatch, empty=False)

    # Act
    page = _run_page()

    # Assert
    assert not page.exception
    assert [box.value for box in page.selectbox] == ["tokyo", 2026]
    assert not page.info
    assert len(page.dataframe) == 4


def test_page_says_so_when_the_choice_has_no_data(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _replace_reads(monkeypatch, empty=True)

    page = _run_page()

    assert not page.exception
    assert len(page.info) == 4


def test_page_reports_an_unreachable_storage(monkeypatch: pytest.MonkeyPatch) -> None:
    def fail() -> None:
        raise OSError("no route to storage")

    monkeypatch.setattr(power_page, "load_choices", fail)

    page = _run_page()

    assert not page.exception
    assert "no route to storage" in page.error[0].value


def test_page_warns_when_gold_is_empty(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(power_page, "load_choices", lambda: ([], [], None))

    page = _run_page()

    assert not page.exception
    assert len(page.warning) == 1
