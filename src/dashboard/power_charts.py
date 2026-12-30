"""Plotly figures for the power system page. Free of Streamlit, like charts.py."""

from __future__ import annotations

from datetime import date
from typing import cast

import plotly.graph_objects as go
import polars as pl
from plotly.subplots import make_subplots

from dashboard.charts import sequential_colorscale
from dashboard.power_queries import SOURCES
from dashboard.theme import (
    AXIS,
    GRIDLINE,
    SERIES_COLORS,
    TEXT_MUTED,
    TEXT_PRIMARY,
    TEXT_SECONDARY,
    plotly_layout,
)

# One panel per measure on a shared day axis: the scales have nothing in common,
# and two y axes on one plot would show a correlation that is only their fit.
MARKET_PANELS: tuple[tuple[str, str, str], ...] = (
    ("avg_price", "平均価格 (円/kWh)", ".2f"),
    ("demand_gwh", "需要 (GWh/日)", ",.0f"),
    ("renewable_pct", "再エネ比率 (需要に対する %)", ".1f"),
    ("outage_mw", "停止出力 (MW)", ",.0f"),
)

# The kind keeps its colour slot whatever else is shown.
OUTAGE_KINDS: tuple[tuple[str, str], ...] = (
    ("planned_outage_mw", "計画停止"),
    ("unplanned_outage_mw", "計画外停止"),
    ("output_reduction_mw", "出力低下"),
)

# The forecast is off by one to three percent in a usual month. A fixed ceiling
# keeps the colours comparable from one load to the next; the caption states the
# largest value.
ERROR_CLIP_PCT = 5.0

MONTH_TICKS = "%Y-%m"


def _every_day(frame: pl.DataFrame) -> pl.DataFrame:
    """Add the days without a row, so a line breaks there instead of bridging."""
    return frame.sort("target_date").upsample("target_date", every="1d")


def build_market_panels(frame: pl.DataFrame) -> go.Figure:
    """Price, demand, renewables and outages, one above the other."""
    days = _every_day(frame)
    figure = make_subplots(
        rows=len(MARKET_PANELS),
        cols=1,
        shared_xaxes=True,
        vertical_spacing=0.06,
        subplot_titles=[title for _, title, _ in MARKET_PANELS],
    )
    for row, (column, title, number) in enumerate(MARKET_PANELS, start=1):
        figure.add_trace(
            go.Scatter(
                x=days["target_date"].to_list(),
                y=days[column].to_list(),
                mode="lines",
                name=title,
                line={"color": SERIES_COLORS[0], "width": 2},
                connectgaps=False,
                hovertemplate=f"%{{y:{number}}}<extra>{title}</extra>",
            ),
            row=row,
            col=1,
        )
    figure.update_layout(
        plotly_layout(height=820, showlegend=False, hovermode="x unified")
    )
    figure.update_xaxes(
        showgrid=False,
        linecolor=AXIS,
        tickfont={"color": TEXT_MUTED},
        tickformat=MONTH_TICKS,
        hoverformat="%Y-%m-%d",
    )
    figure.update_yaxes(
        gridcolor=GRIDLINE,
        showline=False,
        zeroline=False,
        rangemode="tozero",
        tickformat=",",
        tickfont={"color": TEXT_MUTED},
    )
    figure.update_annotations(
        x=0, xanchor="left", font={"color": TEXT_PRIMARY, "size": 14}
    )
    return figure


def build_outage_kinds(frame: pl.DataFrame, *, today: date) -> go.Figure:
    """Capacity out of service by kind, stacked; a line marks today."""
    # A day without an outage has no row, and there it is really zero.
    days = _every_day(frame).fill_null(0)
    figure = go.Figure()
    for slot, (column, label) in enumerate(OUTAGE_KINDS):
        figure.add_trace(
            go.Scatter(
                x=days["target_date"].to_list(),
                y=days[column].to_list(),
                mode="lines",
                name=label,
                stackgroup="outage",
                # No outline: a day is under two pixels wide, so the usual
                # surface gap would hide the thin bands instead of parting them.
                line={"width": 0, "shape": "hv"},
                fillcolor=SERIES_COLORS[slot],
                hovertemplate=f"%{{y:,.0f}} MW<extra>{label}</extra>",
            )
        )
    first, last = days["target_date"].min(), days["target_date"].max()
    if cast(date, first) <= today <= cast(date, last):
        figure.add_shape(
            type="line",
            x0=today,
            x1=today,
            y0=0,
            y1=1,
            yref="paper",
            line={"color": TEXT_SECONDARY, "width": 1.5, "dash": "dash"},
        )
        figure.add_annotation(
            x=today,
            y=1,
            yref="paper",
            yanchor="bottom",
            text=f"今日 {today:%m/%d}",
            showarrow=False,
            font={"color": TEXT_SECONDARY, "size": 12},
        )
    figure.update_layout(
        plotly_layout(
            height=460,
            hovermode="x unified",
            yaxis={
                "title": "停止出力 (MW)",
                "gridcolor": GRIDLINE,
                "zeroline": False,
                "rangemode": "tozero",
                "tickformat": ",",
                "tickfont": {"color": TEXT_MUTED},
            },
            xaxis={
                "showgrid": False,
                "linecolor": AXIS,
                "tickfont": {"color": TEXT_MUTED},
                "tickformat": MONTH_TICKS,
                "hoverformat": "%Y-%m-%d",
            },
            showlegend=True,
            legend={"orientation": "h", "y": 1.16, "x": 0},
        )
    )
    return figure


def _month_labels(months: list[date]) -> list[str]:
    return [f"{month:%Y-%m}" for month in months]


def build_source_shares(frame: pl.DataFrame) -> go.Figure:
    """Source x month, coloured by the share of demand the source covered.

    The share is printed in every cell: thermal takes most of the ramp, and the
    difference between 1% and 5% cannot be read off the colour alone.
    """
    pivot = frame.pivot(on="month", index="source", values="demand_pct")
    months = sorted(frame["month"].unique().to_list())
    order = [name for name in SOURCES if name in set(pivot["source"])]
    rows = pivot.join(
        pl.DataFrame({"source": order, "position": range(len(order))}), on="source"
    ).sort("position")
    figure = go.Figure(
        go.Heatmap(
            z=rows.select([str(month) for month in months]).to_numpy(),
            x=_month_labels(months),
            y=[SOURCES[name] for name in rows["source"]],
            colorscale=sequential_colorscale(),
            zmin=0,
            zmax=100,
            xgap=2,
            ygap=2,
            texttemplate="%{z:.0f}",
            colorbar={"title": "%", "outlinewidth": 0},
            hovertemplate="%{y} %{x}<br>需要の %{z:.1f}%<extra></extra>",
        )
    )
    figure.update_layout(
        plotly_layout(
            height=420,
            xaxis={"showgrid": False, "type": "category"},
            yaxis={"showgrid": False, "autorange": "reversed"},
        )
    )
    return figure


def build_forecast_errors(frame: pl.DataFrame) -> go.Figure:
    """Area x month, coloured by the mean absolute error of the forecast."""
    months = pl.date_range(
        cast(date, frame["month"].min()),
        cast(date, frame["month"].max()),
        interval="1mo",
        eager=True,
    ).to_list()
    areas = sorted(frame["area_name"].unique().to_list())
    values = {
        (row["area_name"], row["month"]): row["mean_abs_error_pct"]
        for row in frame.iter_rows(named=True)
    }
    figure = go.Figure(
        go.Heatmap(
            z=[[values.get((area, month)) for month in months] for area in areas],
            x=months,
            y=areas,
            colorscale=sequential_colorscale(),
            zmin=0,
            zmax=ERROR_CLIP_PCT,
            ygap=2,
            colorbar={"title": "%", "outlinewidth": 0},
            hovertemplate="%{y} %{x|%Y-%m}<br>誤差 %{z:.1f}%<extra></extra>",
        )
    )
    figure.update_layout(
        plotly_layout(
            height=420,
            xaxis={"showgrid": False, "tickformat": MONTH_TICKS},
            yaxis={"showgrid": False, "autorange": "reversed"},
        )
    )
    return figure
