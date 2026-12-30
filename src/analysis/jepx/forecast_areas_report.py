"""Stage 6: the tables, the two verdicts and the charts."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from pathlib import Path

import polars as pl

from analysis.jepx.forecast import PRICE_FLOOR, SLOTS, error_table
from analysis.jepx.forecast_areas import (
    SERIES,
    SYSTEM,
    SYSTEM_PLUS_GAP,
    adjusted_band,
    band_table,
    system_plus_gap,
)
from analysis.jepx.forecast_weather import (
    ADOPTION_YEARS,
    CANDIDATE,
    CURRENT,
    SIMPLE_METHODS,
    gain_interval,
    with_spikes,
)
from analysis.jepx.plots import (
    plot_area_errors,
    plot_band_coverage,
    plot_band_days,
    style,
)

SIMPLE, MODEL, ADJUSTED = "simple", "model", "adjusted"
BANDS = {
    SIMPLE: ("simple_low", "simple_high"),
    MODEL: ("low", "high"),
    ADJUSTED: ("adjusted_low", "adjusted_high"),
}
RIVALS = (*SIMPLE_METHODS, CURRENT, SYSTEM_PLUS_GAP)
# The rule fixed in the design before the results.
COVERAGE_RANGE = (0.7, 0.9)
CHART_DAYS = 14


def areas_that_pass(errors: pl.DataFrame, rivals: Sequence[str]) -> list[str]:
    """The areas whose forecast beats every rival one day ahead in both years."""
    wins = pl.col(CANDIDATE) < pl.min_horizontal(rivals)
    return (
        errors.group_by("series", maintain_order=True)
        .agg(wins.all().alias("passes"), pl.len().alias("years"))
        .filter(pl.col("passes") & (pl.col("years") == len(ADOPTION_YEARS)))["series"]
        .to_list()
    )


def band_verdict(table: pl.DataFrame) -> str | None:
    """The band to adopt: the model's, else the adjusted one, else none.

    In both years its quantile loss has to be below the simple band's and its
    coverage inside 70-90%.
    """
    years = sorted(table["fy"].unique())
    if years != list(ADOPTION_YEARS):
        needed = " and ".join(f"FY{year}" for year in ADOPTION_YEARS)
        raise ValueError(f"the rule needs {needed}, got {years}")
    simple = table.filter(pl.col("band") == SIMPLE).select("fy", simple_loss="loss")
    passes = (pl.col("loss") < pl.col("simple_loss")) & pl.col("coverage").is_between(
        *COVERAGE_RANGE
    )
    judged = table.join(simple, on="fy").group_by("band").agg(passes.all())
    adopted = set(judged.filter(pl.col("loss"))["band"])
    return next((band for band in (MODEL, ADJUSTED) if band in adopted), None)


def _errors(frame: pl.DataFrame, by: list[str], methods: Sequence[str]) -> pl.DataFrame:
    table = error_table(frame, by, methods)
    return table.select(*by, *(pl.col(f"mae_{name}").alias(name) for name in methods))


def closest_rivals(ahead: pl.DataFrame) -> pl.DataFrame:
    """Per area and year, the best rival and how far the forecast is below it.

    The interval says how sure the lead is; the verdict does not use it.
    """
    rows = []
    for (series, year), part in ahead.group_by("series", "fy", maintain_order=True):
        errors = _errors(part, ["fy"], RIVALS)
        rival = min(RIVALS, key=lambda name: errors[name].item())
        lead, low, high = gain_interval(part, rival, CANDIDATE)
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
    return pl.DataFrame(rows).sort("series", "fy")


def _format(title: str, table: pl.DataFrame) -> str:
    with pl.Config(tbl_rows=90, tbl_cols=20, tbl_width_chars=200, float_precision=3):
        return f"## {title}\n{table}"


def _area_sections(
    areas: pl.DataFrame, out_dir: Path, period: str
) -> tuple[list[str], list[str]]:
    methods = (*RIVALS, CANDIDATE)
    ahead = areas.filter(pl.col("h") == 1)
    errors = _errors(ahead, ["series", "fy"], methods)
    passed = areas_that_pass(errors, RIVALS)
    with style():
        plot_area_errors(errors, SIMPLE_METHODS, period, out_dir / "13_area_error.png")
    return [
        _format("area prices, one day ahead, mean absolute error", errors),
        _format(
            "lead over the closest rival, 95% interval by weeks", closest_rivals(ahead)
        ),
        _format(
            "area prices, three and six days ahead",
            _errors(
                areas.filter(pl.col("h").is_in([3, 6])), ["series", "fy", "h"], methods
            ),
        ),
        _format(
            "area prices, one day ahead, spikes",
            _errors(ahead.filter("spike"), ["series", "fy"], methods),
        ),
    ], passed


def _band_sections(system: pl.DataFrame, areas: pl.DataFrame) -> tuple[list[str], str]:
    ahead = system.filter(pl.col("h") == 1)
    adopted = band_verdict(band_table(ahead, ["fy"], BANDS))
    by_area = band_table(areas.filter(pl.col("h") == 1), ["series", "fy"], BANDS)
    passing = {
        name: band_verdict(part)
        for (name,), part in by_area.group_by("series", maintain_order=True)
    }
    floor = ahead.with_columns((pl.col("actual") <= PRICE_FLOOR).alias("at_floor"))
    return [
        _format("system price band", band_table(system, ["fy", "h"], BANDS)),
        _format(
            "system price band by spike", band_table(ahead, ["fy", "spike"], BANDS)
        ),
        _format("at the 0.01 yen floor", band_table(floor, ["fy", "at_floor"], BANDS)),
        _format("area price bands, one day ahead", by_area),
        f"band by area: {passing}",
    ], adopted or "none"


def area_rows(frames: Mapping[str, pl.DataFrame]) -> pl.DataFrame:
    """The nine areas in one frame, each with the spikes of its own prices."""
    system = frames[SYSTEM]
    return pl.concat(
        with_spikes(adjusted_band(system_plus_gap(frames[name], system))).with_columns(
            pl.lit(name).alias("series")
        )
        for name in SERIES
        if name != SYSTEM
    )


def run_forecast_areas(frames: Mapping[str, pl.DataFrame], out_dir: Path) -> str:
    """Score the saved forecasts of all ten series; tables as text, three charts."""
    system = with_spikes(adjusted_band(frames[SYSTEM]))
    areas = area_rows(frames)
    period = f"{system['day'].min()}〜{system['day'].max()}"
    out_dir.mkdir(parents=True, exist_ok=True)
    area_text, passed = _area_sections(areas, out_dir, period)
    band_text, adopted = _band_sections(system, areas)
    with style():
        plot_band_coverage(
            band_table(system, ["fy", "h"], BANDS),
            period,
            out_dir / "14_band_coverage.png",
        )
        ahead = system.filter(pl.col("h") == 1).sort("day", "slot")
        plot_band_days(
            ahead.tail(CHART_DAYS * SLOTS), BANDS, out_dir / "15_band_days.png"
        )
    return "\n\n".join(
        [
            f"scored {period}, yen per kWh",
            *area_text,
            f"areas that pass: {len(passed)} of {len(SERIES) - 1} {passed}",
            *band_text,
            f"band adopted: {adopted}",
        ]
    )
