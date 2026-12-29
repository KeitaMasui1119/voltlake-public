"""Unit tests for the power system page's figures."""

from __future__ import annotations

from datetime import date
from typing import Any

import plotly.graph_objects as go
import polars as pl

from dashboard.power_charts import (
    MARKET_PANELS,
    OUTAGE_KINDS,
    build_forecast_errors,
    build_market_panels,
    build_outage_kinds,
    build_source_shares,
)
from dashboard.theme import SERIES_COLORS

APRIL_1 = date(2026, 4, 1)
APRIL_2 = date(2026, 4, 2)
APRIL_3 = date(2026, 4, 3)


def _traces(figure: go.Figure) -> list[Any]:
    """The figure's traces; Plotly's own types do not describe them."""
    return list(figure.data)  # pyright: ignore[reportArgumentType]


def _layout(figure: go.Figure) -> Any:
    return figure.layout


def _outage_frame(days: list[date]) -> pl.DataFrame:
    return pl.DataFrame(
        {
            "target_date": days,
            "planned_outage_mw": [700.0] * len(days),
            "unplanned_outage_mw": [300.0] * len(days),
            "output_reduction_mw": [50.0] * len(days),
        }
    )


def test_market_panels_give_each_measure_its_own_axis() -> None:
    """Two scales on one plot would show a correlation that is only their fit."""
    # Arrange
    frame = pl.DataFrame(
        {
            "target_date": [APRIL_1, APRIL_2],
            "avg_price": [10.0, 12.0],
            "demand_gwh": [800.0, 810.0],
            "renewable_pct": [20.0, 25.0],
            "outage_mw": [30_000.0, 31_000.0],
        }
    )

    # Act
    figure = build_market_panels(frame)

    # Assert
    assert [trace.yaxis for trace in _traces(figure)] == ["y", "y2", "y3", "y4"]
    assert [list(trace.y) for trace in _traces(figure)] == [
        frame[column].to_list() for column, _, _ in MARKET_PANELS
    ]


def test_market_panels_break_the_line_on_a_missing_day() -> None:
    """April 2 has no row: the line must stop there, not run through it."""
    # Arrange
    frame = pl.DataFrame(
        {
            "target_date": [APRIL_1, APRIL_3],
            "avg_price": [10.0, 12.0],
            "demand_gwh": [800.0, None],
            "renewable_pct": [20.0, None],
            "outage_mw": [30_000.0, 31_000.0],
        }
    )

    # Act
    figure = build_market_panels(frame)

    # Assert
    price, demand = _traces(figure)[:2]
    assert list(price.x) == [APRIL_1, APRIL_2, APRIL_3]
    assert list(price.y) == [10.0, None, 12.0]
    assert list(demand.y) == [800.0, None, None]
    assert price.connectgaps is False


def test_outage_kinds_stack_in_a_fixed_order_and_colour() -> None:
    figure = build_outage_kinds(_outage_frame([APRIL_1, APRIL_2]), today=APRIL_1)

    assert [trace.name for trace in _traces(figure)] == [
        label for _, label in OUTAGE_KINDS
    ]
    assert [trace.fillcolor for trace in _traces(figure)] == list(SERIES_COLORS)
    assert {trace.stackgroup for trace in _traces(figure)} == {"outage"}


def test_outage_kinds_drop_to_zero_on_a_day_without_an_outage() -> None:
    figure = build_outage_kinds(_outage_frame([APRIL_1, APRIL_3]), today=APRIL_1)

    assert list(_traces(figure)[0].y) == [700.0, 0.0, 700.0]


def test_outage_kinds_mark_today_only_inside_the_period() -> None:
    frame = _outage_frame([APRIL_1, APRIL_2])

    inside = build_outage_kinds(frame, today=APRIL_2)
    outside = build_outage_kinds(frame, today=APRIL_3)

    assert [shape.x0 for shape in _layout(inside).shapes] == [APRIL_2]
    assert _layout(inside).annotations[0].text == "今日 04/02"
    assert len(_layout(outside).shapes) == 0


def test_source_shares_list_the_sources_in_a_fixed_order() -> None:
    """A source blank for the whole year has no row and simply is not listed."""
    # Arrange
    frame = pl.DataFrame(
        {
            "month": [APRIL_1, APRIL_1, date(2026, 5, 1)],
            "source": ["wind_mwh", "nuclear_mwh", "nuclear_mwh"],
            "demand_pct": [2.0, 30.0, 31.0],
        }
    )

    # Act
    heatmap = _traces(build_source_shares(frame))[0]

    # Assert
    assert list(heatmap.y) == ["原子力", "風力"]
    assert list(heatmap.x) == ["2026-04", "2026-05"]
    assert heatmap.z[0].tolist() == [30.0, 31.0]
    assert heatmap.z[1][0] == 2.0


def test_forecast_errors_leave_a_month_without_data_blank() -> None:
    """February and Chubu's January were never loaded; neither may read as 0%."""
    # Arrange
    january, march = date(2026, 1, 1), date(2026, 3, 1)
    frame = pl.DataFrame(
        {
            "month": [january, march, march],
            "area_name": ["tokyo", "tokyo", "chubu"],
            "mean_abs_error_pct": [1.0, 2.0, 3.0],
        }
    )

    # Act
    heatmap = _traces(build_forecast_errors(frame))[0]

    # Assert
    assert list(heatmap.y) == ["chubu", "tokyo"]
    assert list(heatmap.x) == [january, date(2026, 2, 1), march]
    assert [list(row) for row in heatmap.z] == [[None, None, 3.0], [1.0, None, 2.0]]
