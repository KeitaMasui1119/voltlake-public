"""Plotly figures for the JEPX dashboard.

Kept free of Streamlit so each figure can be built, tested and screenshotted
without a running server. ``app.py`` is only the glue that fetches a frame,
hands it here, and renders the result.

Colour choices and the reasoning behind them live in ``theme.py``.
"""

from __future__ import annotations

from datetime import date
from typing import cast

import plotly.graph_objects as go
import polars as pl

from analysis.jepx.battery import CEILING, PERSISTENCE
from dashboard.battery_income import AVG7D
from dashboard.queries import FISCAL_YEAR_START_MONTH, slot_label
from dashboard.theme import (
    SEQUENTIAL_BLUE,
    SERIES_COLORS,
    TEXT_SECONDARY,
    plotly_layout,
)

# Prices span two orders of magnitude once the 2021 crisis is in range, so a
# linear ramp to the true maximum flattens every ordinary day into the
# lightest step. Clip the ramp here and state the real peak in the caption.
HEATMAP_CLIP_QUANTILE = 0.99


def sequential_colorscale() -> list[list[object]]:
    """Spread the one-hue ramp evenly across 0..1."""
    last = len(SEQUENTIAL_BLUE) - 1
    return [[index / last, color] for index, color in enumerate(SEQUENTIAL_BLUE)]


def price_heatmap_bounds(frame: pl.DataFrame) -> tuple[float, float]:
    """Return the colour ceiling and the true peak for the caption."""
    if frame.is_empty():
        return 0.0, 0.0
    quantile = frame["area_price"].quantile(HEATMAP_CLIP_QUANTILE)
    peak = frame["area_price"].max()
    return (
        float(cast(float, quantile) if quantile is not None else 0.0),
        float(cast(float, peak) if peak is not None else 0.0),
    )


def build_price_heatmap(frame: pl.DataFrame) -> go.Figure:
    """Delivery date x time code, coloured by area price."""
    pivot = frame.pivot(on="time_code", index="delivery_date", values="area_price")
    time_codes = sorted(
        int(column) for column in pivot.columns if column != "delivery_date"
    )
    upper, _ = price_heatmap_bounds(frame)

    figure = go.Figure(
        go.Heatmap(
            z=pivot.select([str(code) for code in time_codes]).to_numpy(),
            x=[slot_label(code) for code in time_codes],
            y=pivot["delivery_date"].to_list(),
            colorscale=sequential_colorscale(),
            zmin=0,
            zmax=upper or None,
            colorbar={"title": "円/kWh", "outlinewidth": 0},
            hovertemplate="%{y} %{x}<br>%{z:.2f} 円/kWh<extra></extra>",
        )
    )
    figure.update_layout(
        plotly_layout(
            height=560,
            xaxis={"title": "時刻 (JST)", "showgrid": False},
            yaxis={"title": "受渡日", "showgrid": False},
        )
    )
    return figure


def build_split_rate_heatmap(frame: pl.DataFrame) -> go.Figure:
    """Fiscal year x area, coloured by the share of slots that split."""
    pivot = frame.pivot(on="area_name", index="fiscal_year", values="split_pct")
    areas = [column for column in pivot.columns if column != "fiscal_year"]

    figure = go.Figure(
        go.Heatmap(
            z=pivot.select(areas).to_numpy(),
            x=areas,
            y=pivot["fiscal_year"].to_list(),
            colorscale=sequential_colorscale(),
            zmin=0,
            zmax=100,
            colorbar={"title": "%", "outlinewidth": 0},
            hovertemplate="FY%{y} %{x}<br>分断率 %{z:.1f}%<extra></extra>",
        )
    )
    figure.update_layout(
        plotly_layout(
            height=560,
            xaxis={"title": "エリア", "showgrid": False},
            yaxis={"title": "年度", "showgrid": False, "dtick": 1},
        )
    )
    return figure


def assign_series_slots[Key](
    selected: list[Key], previous: dict[Key, int] | None = None
) -> dict[Key, int]:
    """Map each series (a fiscal year, an area) to a colour slot.

    Survivors keep the slot they already had.

    Colour follows the entity, never its rank: deselecting one series must not
    repaint the others. Assigning by position in the current selection would
    do exactly that, so a series keeps the slot it was first given and only
    releases it when it leaves the selection.
    """
    kept = {year: slot for year, slot in (previous or {}).items() if year in selected}
    used = set(kept.values())
    for year in selected:
        if year in kept:
            continue
        free = next(
            (slot for slot in range(len(SERIES_COLORS)) if slot not in used), None
        )
        if free is None:  # more years than slots; the caller caps the selection
            break
        kept[year] = free
        used.add(free)
    return kept


def build_intraday_profile(
    frame: pl.DataFrame, *, series_slots: dict[int, int] | None = None
) -> go.Figure:
    """One line per fiscal year, each labelled at its right end.

    The direct labels are not decoration: the validator flags one series
    colour as sub-3:1 on the light surface, and visible labels are its
    documented relief, so identity never rests on hue alone.
    """
    figure = go.Figure()
    fiscal_years = sorted(frame["fiscal_year"].unique().to_list())
    slots = series_slots or assign_series_slots(fiscal_years)

    for fiscal_year in fiscal_years:
        series = frame.filter(pl.col("fiscal_year") == fiscal_year).sort("time_code")
        if series.is_empty():
            continue
        color = SERIES_COLORS[slots.get(fiscal_year, 0) % len(SERIES_COLORS)]
        figure.add_trace(
            go.Scatter(
                x=[slot_label(code) for code in series["time_code"].to_list()],
                y=series["avg_price"].to_list(),
                mode="lines",
                name=f"FY{fiscal_year}",
                line={"color": color, "width": 2},
                hovertemplate=(
                    f"FY{fiscal_year} %{{x}}<br>%{{y:.2f}} 円/kWh<extra></extra>"
                ),
            )
        )
        figure.add_annotation(
            x=slot_label(int(series["time_code"][-1])),
            y=float(series["avg_price"][-1]),
            text=f"FY{fiscal_year}",
            showarrow=False,
            xanchor="left",
            xshift=6,
            font={"color": TEXT_SECONDARY, "size": 12},
        )

    figure.update_layout(
        plotly_layout(
            height=460,
            xaxis={"title": "時刻 (JST)", "showgrid": False},
            yaxis={"title": "平均エリア価格 (円/kWh)"},
            showlegend=True,
            legend={"orientation": "h", "y": 1.12, "x": 0},
        )
    )
    return figure


def _with_alpha(hex_color: str, alpha: float) -> str:
    """``#rrggbb`` as an ``rgba()`` string, for the translucent percentile band."""
    red, green, blue = (int(hex_color[i : i + 2], 16) for i in (1, 3, 5))
    return f"rgba({red},{green},{blue},{alpha})"


def build_monthly_trend(
    frame: pl.DataFrame, *, series_slots: dict[str, int] | None = None
) -> go.Figure:
    """Monthly mean area price per area, with its 5th-95th percentile band.

    The band is what the mean hides: a month can average 12 yen with half its
    slots near zero and the rest far above. Each line carries a direct label
    for the same contrast reason as the intraday chart.
    """
    figure = go.Figure()
    areas = sorted(frame["area_name"].unique().to_list())
    slots = series_slots or assign_series_slots(areas)

    for area in areas:
        series = frame.filter(pl.col("area_name") == area).sort("delivery_month")
        if series.is_empty():
            continue
        color = SERIES_COLORS[slots.get(area, 0) % len(SERIES_COLORS)]
        months = series["delivery_month"].to_list()
        figure.add_trace(
            go.Scatter(
                x=months,
                y=series["p95_price"].to_list(),
                mode="lines",
                line={"width": 0},
                hoverinfo="skip",
                showlegend=False,
            )
        )
        figure.add_trace(
            go.Scatter(
                x=months,
                y=series["p05_price"].to_list(),
                mode="lines",
                line={"width": 0},
                fill="tonexty",
                fillcolor=_with_alpha(color, 0.15),
                hoverinfo="skip",
                showlegend=False,
            )
        )
        figure.add_trace(
            go.Scatter(
                x=months,
                y=series["avg_price"].to_list(),
                mode="lines",
                name=area,
                line={"color": color, "width": 2},
                hovertemplate=(
                    f"{area} %{{x|%Y-%m}}<br>平均 %{{y:.2f}} 円/kWh<extra></extra>"
                ),
            )
        )
        figure.add_annotation(
            x=months[-1],
            y=float(series["avg_price"][-1]),
            text=area,
            showarrow=False,
            xanchor="left",
            xshift=6,
            font={"color": TEXT_SECONDARY, "size": 12},
        )

    figure.update_layout(
        plotly_layout(
            height=460,
            xaxis={"title": "月", "showgrid": False},
            yaxis={"title": "エリア価格 (円/kWh)"},
            showlegend=True,
            legend={"orientation": "h", "y": 1.12, "x": 0},
        )
    )
    return figure


# Event types keep one colour slot each, so the colour follows the type.
EVENT_TYPE_SLOTS = {"SPIKE": 1, "FLOOR": 0}


def monthly_event_counts(frame: pl.DataFrame) -> pl.DataFrame:
    """Count events per calendar month and type."""
    if frame.is_empty():
        return pl.DataFrame(
            schema={
                "month": pl.Date,
                "event_type": pl.String,
                "event_count": pl.UInt32,
            }
        )
    return (
        frame.with_columns(pl.col("delivery_date").dt.truncate("1mo").alias("month"))
        .group_by("month", "event_type")
        .agg(pl.len().alias("event_count"))
        .sort("month", "event_type")
    )


def build_event_counts(frame: pl.DataFrame) -> go.Figure:
    """Events per month, one bar group per type (SPIKE / FLOOR)."""
    counts = monthly_event_counts(frame)
    figure = go.Figure()
    for event_type in ("FLOOR", "SPIKE"):
        series = counts.filter(pl.col("event_type") == event_type)
        if series.is_empty():
            continue
        figure.add_trace(
            go.Bar(
                x=series["month"].to_list(),
                y=series["event_count"].to_list(),
                name=event_type,
                marker={"color": SERIES_COLORS[EVENT_TYPE_SLOTS[event_type]]},
                hovertemplate=(
                    f"{event_type} %{{x|%Y-%m}}<br>%{{y}} 件<extra></extra>"
                ),
            )
        )
    figure.update_layout(
        plotly_layout(
            height=360,
            barmode="group",
            xaxis={"title": "月", "showgrid": False},
            yaxis={"title": "イベント件数"},
            showlegend=True,
            legend={"orientation": "h", "y": 1.15, "x": 0},
        )
    )
    return figure


# What each plan is called on the page. The simple plans keep a colour slot each;
# the ceiling is a limit rather than a plan, so it stays a neutral line.
BATTERY_PLAN_LABELS = {
    CEILING: "上限（価格を先に知っていた場合）",
    AVG7D: "直近7日平均で計画",
    PERSISTENCE: "前日の価格で計画",
}
BATTERY_PLAN_SLOTS = {AVG7D: 0, PERSISTENCE: 1}


def _fiscal_months(fiscal_year: int) -> list[date]:
    start = date(fiscal_year, FISCAL_YEAR_START_MONTH, 1)
    return pl.date_range(
        start, date(fiscal_year + 1, 3, 1), interval="1mo", eager=True
    ).to_list()


def build_battery_income(months: pl.DataFrame, *, fiscal_year: int) -> go.Figure:
    """Mean yen per day by month: the simple plans as bars under the ceiling.

    All twelve months keep their place, so a year in progress does not stretch
    its few bars over the whole width.
    """
    whole_year = pl.DataFrame({"month": _fiscal_months(fiscal_year)}).join(
        months, on="month", how="left", maintain_order="left"
    )
    labels = [f"{month:%Y-%m}" for month in whole_year["month"]]
    figure = go.Figure(
        go.Scatter(
            x=labels,
            y=whole_year[CEILING].to_list(),
            mode="lines+markers",
            name=BATTERY_PLAN_LABELS[CEILING],
            line={"color": TEXT_SECONDARY, "width": 2},
            marker={"size": 8},
            hovertemplate="%{y:,.0f} 円/日",
        )
    )
    for plan, slot in BATTERY_PLAN_SLOTS.items():
        figure.add_trace(
            go.Bar(
                x=labels,
                y=whole_year[plan].to_list(),
                name=BATTERY_PLAN_LABELS[plan],
                marker={"color": SERIES_COLORS[slot]},
                hovertemplate="%{y:,.0f} 円/日",
            )
        )
    figure.update_layout(
        plotly_layout(
            height=420,
            barmode="group",
            bargap=0.5,
            bargroupgap=0.06,
            hovermode="x unified",
            xaxis={"title": "月", "showgrid": False, "type": "category"},
            yaxis={
                "title": "1日あたりの収入 (円)",
                "tickformat": ",",
                "zeroline": True,
            },
            showlegend=True,
            legend={"orientation": "h", "y": 1.15, "x": 0},
        )
    )
    return figure
