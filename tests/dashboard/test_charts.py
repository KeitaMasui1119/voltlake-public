"""Unit tests for the dashboard's Plotly figures.

The figures are built without Streamlit, so their structure can be asserted
directly. What matters here is the handful of rules a chart is easy to break:
colour follows the entity rather than its rank, magnitude gets one sequential
hue, and every line carries a direct label because one series colour sits
below 3:1 on the light surface.
"""

from __future__ import annotations

from datetime import date

import polars as pl
import pytest

from dashboard.charts import (
    assign_series_slots,
    build_battery_income,
    build_event_counts,
    build_intraday_profile,
    build_monthly_trend,
    build_price_heatmap,
    build_split_rate_heatmap,
    monthly_event_counts,
    price_heatmap_bounds,
)
from dashboard.theme import MAX_SERIES, SEQUENTIAL_BLUE, SERIES_COLORS


def _profile_frame(years: list[int], *, last_price: float = 10.0) -> pl.DataFrame:
    rows = [
        {
            "fiscal_year": year,
            "time_code": time_code,
            "avg_price": last_price + index,
            "observation_count": 20,
        }
        for index, year in enumerate(years)
        for time_code in (1, 48)
    ]
    return pl.DataFrame(rows)


def test_assign_series_slots_gives_each_year_its_own_slot() -> None:
    assert assign_series_slots([2024, 2025, 2026]) == {2024: 0, 2025: 1, 2026: 2}


def test_assign_series_slots_keeps_survivors_when_one_is_removed() -> None:
    """Colour follows the entity: deselecting a year must not repaint the rest.

    Assigning by position would move FY2026 from slot 2 to slot 1 here, which
    is the anti-pattern this function exists to avoid.
    """
    # Arrange
    previous = assign_series_slots([2024, 2025, 2026])

    # Act
    after = assign_series_slots([2024, 2026], previous)

    # Assert
    assert after == {2024: 0, 2026: 2}


def test_assign_series_slots_reuses_a_freed_slot_for_a_newcomer() -> None:
    # Arrange
    previous = assign_series_slots([2024, 2025, 2026])

    # Act
    after = assign_series_slots([2024, 2026, 2020], previous)

    # Assert
    assert after[2024] == 0  # unchanged
    assert after[2026] == 2  # unchanged
    assert after[2020] == 1  # took the slot FY2025 released


def test_assign_series_slots_stops_at_the_palette_size() -> None:
    """The palette validates three slots; a fourth is not a generated hue."""
    assigned = assign_series_slots([2021, 2022, 2023, 2024])

    assert len(assigned) == MAX_SERIES


def test_intraday_profile_draws_one_line_and_one_label_per_year() -> None:
    """Every line is directly labelled, so identity never rests on hue alone."""
    # Arrange
    frame = _profile_frame([2015, 2025])

    # Act
    figure = build_intraday_profile(frame)

    # Assert
    assert len(figure.data) == 2  # pyright: ignore[reportArgumentType]
    assert len(figure.layout.annotations) == 2  # pyright: ignore[reportArgumentType]
    assert {a.text for a in figure.layout.annotations} == {  # pyright: ignore[reportOptionalIterable]
        "FY2015",
        "FY2025",
    }


def test_intraday_profile_honours_the_slot_assignment() -> None:
    # Arrange
    frame = _profile_frame([2015, 2025])

    # Act
    figure = build_intraday_profile(frame, series_slots={2015: 2, 2025: 0})

    # Assert
    colors = {trace.name: trace.line.color for trace in figure.data}  # pyright: ignore[reportAttributeAccessIssue]
    assert colors == {"FY2015": SERIES_COLORS[2], "FY2025": SERIES_COLORS[0]}


def test_intraday_profile_keeps_a_legend_for_multiple_series() -> None:
    figure = build_intraday_profile(_profile_frame([2015, 2025]))

    assert figure.layout.showlegend is True


def test_price_heatmap_clips_the_ramp_at_the_99th_percentile() -> None:
    """A single 2021-style spike must not flatten every ordinary day."""
    # Arrange
    prices = [10.0] * 99 + [250.0]
    frame = pl.DataFrame(
        {
            "delivery_date": [date(2026, 4, 1)] * 100,
            "time_code": list(range(1, 101)),
            "area_price": prices,
        }
    )

    # Act
    upper, peak = price_heatmap_bounds(frame)

    # Assert
    assert peak == 250.0
    assert upper < peak  # the ramp stops well below the outlier


def test_price_heatmap_bounds_are_zero_for_an_empty_frame() -> None:
    frame = pl.DataFrame(
        schema={
            "delivery_date": pl.Date,
            "time_code": pl.Int32,
            "area_price": pl.Float64,
        }
    )

    assert price_heatmap_bounds(frame) == (0.0, 0.0)


def test_price_heatmap_uses_one_sequential_hue() -> None:
    """Magnitude gets a single hue, light to dark -- never a rainbow."""
    # Arrange
    frame = pl.DataFrame(
        {
            "delivery_date": [date(2026, 4, 1), date(2026, 4, 1)],
            "time_code": [1, 2],
            "area_price": [10.0, 20.0],
        }
    )

    # Act
    figure = build_price_heatmap(frame)

    # Assert
    scale_colors = [str(step[1]) for step in figure.data[0].colorscale]  # pyright: ignore[reportAttributeAccessIssue,reportIndexIssue]
    assert scale_colors == list(SEQUENTIAL_BLUE)


def test_split_rate_heatmap_pins_the_scale_to_a_full_percentage() -> None:
    # Arrange
    frame = pl.DataFrame(
        {
            "fiscal_year": [2025, 2025, 2026, 2026],
            "area_name": ["tokyo", "kyushu"] * 2,
            "split_pct": [10.0, 20.0, 90.0, 95.0],
        }
    )

    # Act
    figure = build_split_rate_heatmap(frame)

    # Assert: a rate chart whose scale floated with the data would misread
    # across filters.
    assert figure.data[0].zmin == 0  # pyright: ignore[reportAttributeAccessIssue]
    assert figure.data[0].zmax == 100  # pyright: ignore[reportAttributeAccessIssue]


@pytest.mark.parametrize(
    "builder",
    [build_price_heatmap, build_split_rate_heatmap],
    ids=["price", "split"],
)
def test_heatmaps_drop_the_gridlines_behind_the_cells(builder) -> None:
    """Gridlines under a filled grid are noise."""
    # Arrange
    frame = (
        pl.DataFrame(
            {
                "delivery_date": [date(2026, 4, 1)],
                "time_code": [1],
                "area_price": [10.0],
            }
        )
        if builder is build_price_heatmap
        else pl.DataFrame(
            {"fiscal_year": [2026], "area_name": ["tokyo"], "split_pct": [50.0]}
        )
    )

    # Act
    figure = builder(frame)

    # Assert
    assert figure.layout.xaxis.showgrid is False
    assert figure.layout.yaxis.showgrid is False


def _monthly_frame(areas: list[str]) -> pl.DataFrame:
    return pl.DataFrame(
        [
            {
                "delivery_month": date(2026, month, 1),
                "area_name": area,
                "avg_price": 10.0 + month,
                "p05_price": 1.0,
                "p95_price": 30.0,
            }
            for area in areas
            for month in (4, 5, 6)
        ]
    )


def test_assign_series_slots_accepts_area_names() -> None:
    assert assign_series_slots(["tokyo", "kyushu"]) == {"tokyo": 0, "kyushu": 1}


def test_monthly_trend_draws_a_band_and_a_labelled_line_per_area() -> None:
    figure = build_monthly_trend(_monthly_frame(["tokyo", "kyushu"]))

    traces = list(figure.data)  # pyright: ignore[reportArgumentType]
    names = sorted(str(trace.name) for trace in traces if trace.name)  # pyright: ignore[reportAttributeAccessIssue]
    assert names == ["kyushu", "tokyo"]
    assert len(traces) == 6  # upper edge, lower edge and mean per area
    labels = sorted(a.text for a in figure.layout.annotations)  # pyright: ignore[reportOptionalIterable]
    assert labels == ["kyushu", "tokyo"]


def test_monthly_trend_keeps_the_color_an_area_was_given() -> None:
    figure = build_monthly_trend(_monthly_frame(["tokyo"]), series_slots={"tokyo": 2})

    traces = list(figure.data)  # pyright: ignore[reportArgumentType]
    line = next(t for t in traces if t.name == "tokyo")  # pyright: ignore[reportAttributeAccessIssue]
    assert line.line.color == SERIES_COLORS[2]  # pyright: ignore[reportAttributeAccessIssue]


def _events_frame() -> pl.DataFrame:
    return pl.DataFrame(
        {
            "delivery_date": [date(2026, 4, 1), date(2026, 4, 20), date(2026, 5, 3)],
            "event_type": ["SPIKE", "SPIKE", "FLOOR"],
        }
    )


def test_monthly_event_counts_group_by_month_and_type() -> None:
    counts = monthly_event_counts(_events_frame())

    assert counts.select("month", "event_type", "event_count").rows() == [
        (date(2026, 4, 1), "SPIKE", 2),
        (date(2026, 5, 1), "FLOOR", 1),
    ]


def test_monthly_event_counts_of_an_empty_frame_are_empty() -> None:
    assert monthly_event_counts(_events_frame().clear()).is_empty()


def test_event_counts_color_follows_the_event_type() -> None:
    figure = build_event_counts(_events_frame())

    colors = {t.name: t.marker.color for t in figure.data}  # pyright: ignore[reportAttributeAccessIssue]
    assert colors == {"FLOOR": SERIES_COLORS[0], "SPIKE": SERIES_COLORS[1]}


def test_event_counts_skip_a_type_with_no_events() -> None:
    only_spikes = _events_frame().filter(pl.col("event_type") == "SPIKE")

    figure = build_event_counts(only_spikes)

    assert [t.name for t in figure.data] == ["SPIKE"]  # pyright: ignore[reportAttributeAccessIssue]


def _income_months() -> pl.DataFrame:
    return pl.DataFrame(
        {
            "month": [date(2025, 4, 1), date(2025, 6, 1)],
            "ceiling": [6_000.0, 8_000.0],
            "avg7d": [4_000.0, -500.0],
            "persistence": [3_000.0, 5_000.0],
            "day_count": [30, 12],
        }
    )


def test_battery_income_draws_the_plans_as_bars_and_the_ceiling_as_a_line() -> None:
    figure = build_battery_income(_income_months(), fiscal_year=2025)

    ceiling, *plans = figure.data
    assert ceiling.type == "scatter"  # pyright: ignore[reportAttributeAccessIssue]
    # The ceiling is a limit, not a third plan: it stays out of the palette.
    assert ceiling.line.color not in SERIES_COLORS  # pyright: ignore[reportAttributeAccessIssue]
    assert [t.type for t in plans] == ["bar", "bar"]  # pyright: ignore[reportAttributeAccessIssue]
    assert [t.marker.color for t in plans] == list(SERIES_COLORS[:2])  # pyright: ignore[reportAttributeAccessIssue]


def test_battery_income_keeps_the_place_of_a_month_without_data() -> None:
    figure = build_battery_income(_income_months(), fiscal_year=2025)

    for trace in figure.data:
        months = list(trace.x)  # pyright: ignore[reportAttributeAccessIssue]
        assert (months[0], months[-1], len(months)) == ("2025-04", "2026-03", 12)
        assert trace.y[1] is None  # pyright: ignore[reportAttributeAccessIssue]
        assert trace.y[2] is not None  # pyright: ignore[reportAttributeAccessIssue]
