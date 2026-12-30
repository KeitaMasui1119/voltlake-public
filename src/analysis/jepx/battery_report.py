"""Stage 7: the tables, the verdict and the charts."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import date
from pathlib import Path

import polars as pl

from analysis.jepx.battery import (
    CEILING,
    DAILY_KWH,
    PERSISTENCE,
    Battery,
    daily_earnings,
    day_grids,
    past_earnings,
    schedule,
)
from analysis.jepx.forecast_areas import SERIES, SYSTEM, system_plus_gap
from analysis.jepx.forecast_areas_report import RIVALS
from analysis.jepx.forecast_weather import (
    ADOPTION_YEARS,
    CANDIDATE,
    weekly_interval,
)
from analysis.jepx.plots import (
    plot_battery_ceiling,
    plot_battery_day,
    plot_battery_share,
    style,
)

# The verdict is on the first; the others only show whether it would change.
MAIN = Battery()
OTHERS = (Battery(hours=4), Battery(efficiency=0.75), Battery(efficiency=0.95))
METHODS = (*RIVALS, CANDIDATE)
AREAS = tuple(name for name in SERIES if name != SYSTEM)
HISTORY_START = date(2016, 4, 1)
TOP_SHARE = 0.1
LIFETIMES = (10, 15, 20)
CHART_AREA = "tokyo"
KEYS = ("series", "fy")


def forecast_rows(frames: Mapping[str, pl.DataFrame]) -> dict[str, pl.DataFrame]:
    """Each area's forecasts one day ahead, with "system + usual gap" added."""
    ahead = {name: frame.filter(pl.col("h") == 1) for name, frame in frames.items()}
    return {name: system_plus_gap(ahead[name], ahead[SYSTEM]) for name in AREAS}


def forecast_earnings(
    rows: Mapping[str, pl.DataFrame], battery: Battery
) -> pl.DataFrame:
    return pl.concat(
        daily_earnings(frame, METHODS, battery).with_columns(
            pl.lit(name).alias("series")
        )
        for name, frame in rows.items()
    )


def mean_earnings(daily: pl.DataFrame, methods: Sequence[str]) -> pl.DataFrame:
    """Yen per day, by area and fiscal year."""
    return (
        daily.group_by(KEYS, maintain_order=True)
        .agg(pl.len().alias("days"), pl.col(CEILING, *methods).mean())
        .sort("fy", maintain_order=True)
    )


def ceiling_shares(table: pl.DataFrame, methods: Sequence[str]) -> pl.DataFrame:
    """What each method earned as a share of the ceiling."""
    return table.select(*KEYS, *(pl.col(name) / pl.col(CEILING) for name in methods))


def areas_that_pass(table: pl.DataFrame, rivals: Sequence[str]) -> list[str]:
    """The areas whose forecast earns more than every rival in both years."""
    wins = pl.col(CANDIDATE) > pl.max_horizontal(rivals)
    return (
        table.group_by("series", maintain_order=True)
        .agg(wins.all().alias("passes"), pl.len().alias("years"))
        .filter(pl.col("passes") & (pl.col("years") == len(ADOPTION_YEARS)))["series"]
        .to_list()
    )


def best_rivals(daily: pl.DataFrame) -> pl.DataFrame:
    """Per area and year, the rival that earned most and the forecast's lead.

    The interval says how sure the lead is; the verdict does not use it.
    """
    rows = []
    for (series, year), part in daily.group_by(KEYS, maintain_order=True):
        means = part.select(pl.col(RIVALS).mean()).row(0, named=True)
        rival = max(RIVALS, key=lambda name: means[name])
        lead, low, high = weekly_interval(
            part.sort("day")
            .select(pl.col(CANDIDATE) - pl.col(rival))
            .to_series()
            .to_numpy()
        )
        rows.append(
            {
                "series": series,
                "fy": year,
                "rival": rival,
                "lead": lead,
                "low": low,
                "high": high,
            }
        )
    return pl.DataFrame(rows).sort("fy", maintain_order=True)


def top_days(daily: pl.DataFrame, methods: Sequence[str]) -> pl.DataFrame:
    """How much of the ceiling the best tenth of the days holds.

    ``<method>_top`` and ``<method>_other`` are what a method got of the ceiling
    on those days and on the rest.
    """
    rank = pl.col(CEILING).rank("ordinal", descending=True).over(KEYS)
    count = (pl.len().over(KEYS) * TOP_SHARE).round().clip(lower_bound=1)
    top = pl.col("top")
    return (
        daily.with_columns((rank <= count).alias("top"))
        .group_by(KEYS, maintain_order=True)
        .agg(
            (pl.col(CEILING).filter(top).sum() / pl.col(CEILING).sum()).alias(
                "ceiling_share"
            ),
            *(
                (
                    pl.col(name).filter(part).sum() / pl.col(CEILING).filter(part).sum()
                ).alias(f"{name}_{label}")
                for name in methods
                for label, part in (("top", top), ("other", ~top))
            ),
        )
        .sort("fy", maintain_order=True)
    )


def break_even(table: pl.DataFrame, methods: Sequence[str]) -> pl.DataFrame:
    """Yen per kWh of battery that this year's earnings repay in each lifetime.

    Undiscounted, and with no cost but the battery: an upper limit on its price.
    """
    return table.select(
        *KEYS,
        *(
            (pl.col(name) * 365 * years / DAILY_KWH).alias(f"{name}_{years}")
            for name in methods
            for years in LIFETIMES
        ),
    )


def _format(title: str, table: pl.DataFrame, precision: int = 0) -> str:
    with pl.Config(
        tbl_rows=120, tbl_cols=20, tbl_width_chars=220, float_precision=precision
    ):
        return f"## {title}\n{table}"


def _past_table(daily: pl.DataFrame) -> pl.DataFrame:
    """Every year's ceiling, what yesterday's hours got, and the top days' part."""
    top = top_days(daily, [PERSISTENCE]).select(*KEYS, "ceiling_share")
    return (
        mean_earnings(daily, [PERSISTENCE])
        .with_columns((pl.col(PERSISTENCE) / pl.col(CEILING)).alias("share"))
        .join(top, on=KEYS, maintain_order="left")
        .rename({"ceiling_share": "top_days_share"})
    )


def _other_batteries(rows: Mapping[str, pl.DataFrame]) -> list[str]:
    sections = []
    for battery in OTHERS:
        table = mean_earnings(forecast_earnings(rows, battery), METHODS)
        passed = areas_that_pass(table, RIVALS)
        shares = ceiling_shares(table, METHODS)
        sections += [
            _format(f"share of the ceiling, {battery.label}", shares, 3),
            f"{battery.label}: {len(passed)} of {len(AREAS)} would pass {passed}",
        ]
    return sections


def _draw(
    past: pl.DataFrame,
    shares: pl.DataFrame,
    example: pl.DataFrame,
    period: str,
    out_dir: Path,
) -> None:
    last = example["day"].max()
    _, grids = day_grids(example.filter(pl.col("day") == last), ["actual", CANDIDATE])
    actual, expected = grids["actual"], grids[CANDIDATE]
    with style():
        plot_battery_ceiling(past, out_dir / "16_battery_ceiling.png")
        plot_battery_share(shares, RIVALS, period, out_dir / "17_battery_share.png")
        plot_battery_day(
            f"{last}、東京",
            actual[0],
            expected[0],
            schedule(actual, MAIN)[0],
            schedule(expected, MAIN)[0],
            out_dir / "18_battery_day.png",
        )


def run_battery(
    prices: pl.DataFrame, frames: Mapping[str, pl.DataFrame], out_dir: Path
) -> str:
    """Judge the saved forecasts by what they would earn; text and three charts."""
    rows = forecast_rows(frames)
    daily = forecast_earnings(rows, MAIN)
    table = mean_earnings(daily, METHODS)
    shares = ceiling_shares(table, METHODS)
    passed = areas_that_pass(table, RIVALS)
    past = _past_table(past_earnings(prices, HISTORY_START, MAIN))
    first_year = table.filter(pl.col("fy") == ADOPTION_YEARS[0])
    period = f"{daily['day'].min()}〜{daily['day'].max()}"
    out_dir.mkdir(parents=True, exist_ok=True)
    _draw(past, shares, rows[CHART_AREA], period, out_dir)
    return "\n\n".join(
        [
            f"scored {period}, {MAIN.label}, yen per day for {DAILY_KWH} kWh bought",
            _format("the ceiling and yesterday's hours, by year", past, 2),
            _format("earnings of each method", table),
            _format("share of the ceiling", shares, 3),
            _format(
                "lead over the best rival, 95% interval by weeks", best_rivals(daily)
            ),
            f"areas that pass: {len(passed)} of {len(AREAS)} {passed}",
            _format(
                "the tenth of the days with the highest ceiling",
                top_days(daily, [PERSISTENCE, CANDIDATE]),
                3,
            ),
            _format(
                "battery price repaid, yen per kWh",
                break_even(first_year, [CEILING, CANDIDATE]),
            ),
            *_other_batteries(rows),
        ]
    )
