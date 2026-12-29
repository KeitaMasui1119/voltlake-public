"""Write the stage 5 charts and return its tables as text."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import polars as pl

from analysis.jepx import plots
from analysis.jepx.drivers import with_levels
from analysis.jepx.drivers_report import DEFAULT_SPLIT
from analysis.jepx.outages import (
    EVENT_RISE_MW,
    add_outages,
    daily_outages,
    daily_panel,
    event_response,
    find_events,
    outage_correlations,
    quiet_days,
    score_outages,
    week_ago_changes,
)
from analysis.jepx.weather import slot_weather, with_weather

CHARTS = ("11_outage_season.png", "12_outage_event.png")
# The end of a retired unit's outage is known from here on.
FIRST_DAY = date(2024, 4, 1)


def _format(title: str, table: pl.DataFrame) -> str:
    with pl.Config(tbl_rows=60, tbl_cols=20, tbl_width_chars=200, float_precision=3):
        return f"## {title}\n{table}"


def _scored_rows(
    prices: pl.DataFrame, daily: pl.DataFrame, weather: pl.DataFrame
) -> pl.DataFrame:
    """Slot prices above their level, for the areas with weather."""
    slots = prices.select(
        "area_name",
        pl.col("delivery_date").alias("day"),
        (pl.col("time_code") - 1).alias("slot"),
        pl.col("area_price").alias("price"),
    ).filter(pl.col("area_name").is_in(weather["area_name"].unique().to_list()))
    leveled = with_levels(slots.sort("area_name", "day", "slot"))
    return add_outages(with_weather(leveled, slot_weather(weather)), daily)


def _event_counts(daily: pl.DataFrame, events: pl.DataFrame) -> pl.DataFrame:
    quiet = quiet_days(daily, events).group_by("area_name").len("quiet_days")
    return (
        events.group_by("area_name")
        .agg(pl.len().alias("events"), pl.col("rise_mw").median().alias("median_rise"))
        .join(quiet, on="area_name", how="full", coalesce=True)
        .sort("area_name")
    )


def run_outages(
    prices: pl.DataFrame,
    outages: pl.DataFrame,
    weather: pl.DataFrame,
    out_dir: Path,
    *,
    until: date,
    first: date = FIRST_DAY,
    split: date = DEFAULT_SPLIT,
) -> str:
    """Set outages beside prices from ``first`` to ``until``, both included."""
    prices = prices.filter(pl.col("delivery_date").is_between(first, until))
    daily = daily_outages(outages, first, until)
    panel = daily_panel(prices, daily)
    events = find_events(daily)
    response = event_response(
        week_ago_changes(panel), events, quiet_days(daily, events)
    )
    scores = score_outages(_scored_rows(prices, daily, weather), split)
    period = f"{first}〜{until}"
    with plots.style():
        plots.plot_outage_season(panel, period, out_dir / CHARTS[0])
        plots.plot_outage_event(response, period, out_dir / CHARTS[1])
    return "\n\n".join(
        [
            f"{panel.height} area days, {period}",
            _format(
                "correlation of the daily price with outages",
                outage_correlations(panel),
            ),
            _format(
                f"mean absolute error, fitted before {split} (gain over the weather)",
                scores,
            ),
            _format(
                f"events: unplanned outage up {EVENT_RISE_MW:.0f} MW or more in a day",
                _event_counts(daily, events),
            ),
            _format(
                "price against the same weekday a week before, over quiet days",
                response,
            ),
        ]
    )
