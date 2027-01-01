"""Stage 8: average the models, judge the average, and look at who wins when.

The rule of ``is_adopted()`` was fixed in docs/design/jepx-model-ensemble.md
before any result. Everything else printed here describes; none of it decides.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import numpy as np
import polars as pl

from analysis.jepx.ensemble import (
    confidence_set,
    every_average,
    fitted_weights,
    recent_weights,
    weighted,
)
from analysis.jepx.forecast import HORIZONS, SLOTS, error_table
from analysis.jepx.forecast_weather import (
    CANDIDATE,
    CURRENT,
    SIMPLE_METHODS,
    gain_interval,
    with_spikes,
)
from analysis.jepx.models import MEMBERS
from analysis.jepx.models_backtest import BASELINE, PROPHET, Details, read_runs
from analysis.jepx.periods import season_expr
from analysis.jepx.plots import style
from analysis.jepx.plots_models import (
    plot_every_average,
    plot_model_correlation,
    plot_model_errors,
    plot_model_hours,
)

MEAN, MEDIAN, RECENT, FITTED = "mean", "median", "recent", "fitted"
COMBINATIONS = (MEAN, MEDIAN, RECENT, FITTED)
METHODS = (
    *SIMPLE_METHODS,
    CURRENT,
    PROPHET,
    CANDIDATE,
    *MEMBERS,
    *COMBINATIONS,
)
KEYS = ("day", "h", "slot")
SLOTS_IN_BLOCK = 6
# The rule is for these days, no fewer and no more: FY2025, and FY2026 so far.
JUDGED_PERIOD = (date(2025, 4, 1), date(2026, 12, 5))
# Stage 4b's day-ahead errors over them. Anything else is another model.
BASELINE_ERRORS = {2025: 1.308, 2026: 2.926}
ROUNDING = 0.0006


@dataclass(frozen=True)
class Comparison:
    """Every method on the judged rows, and the weights the averages used."""

    frame: pl.DataFrame
    fitted: pl.DataFrame
    recent: pl.DataFrame


def _cube(name: str, frame: pl.DataFrame, column: str) -> np.ndarray:
    """(target days, days ahead, slots) of a frame sorted by its keys."""
    days = frame["day"].n_unique()
    if frame.height != days * len(HORIZONS) * SLOTS:
        raise ValueError(f"{name} does not hold every slot of its {days} days")
    return frame[column].to_numpy().reshape(days, len(HORIZONS), SLOTS)


def _aligned(runs: Mapping[str, pl.DataFrame]) -> dict[str, pl.DataFrame]:
    """Sorted runs, after checking that the members cover the same days."""
    ordered = {name: frame.sort(*KEYS) for name, frame in runs.items()}
    first = next(iter(MEMBERS))
    judged_from = ordered[BASELINE]["fy"].min()
    for name, frame in ordered.items():
        wanted = ordered[first]
        if name in (BASELINE, PROPHET):
            wanted = wanted.filter(pl.col("fy") >= judged_from)
        if not frame.select(KEYS).equals(wanted.select(KEYS)):
            raise ValueError(f"{name} covers other days than {first}")
    return ordered


def _weights_by_year(
    years: Sequence[int],
    of_year: Mapping[int, np.ndarray],
    forecasts: np.ndarray,
    actual: np.ndarray,
) -> dict[int, np.ndarray]:
    """Each year's weights, fitted on the forecasts of the year before."""
    return {
        year: fitted_weights(forecasts[:, of_year[year - 1]], actual[of_year[year - 1]])
        for year in years
    }


def compare_forecasts(runs: Mapping[str, pl.DataFrame]) -> Comparison:
    ordered = _aligned(runs)
    names = list(MEMBERS)
    whole = ordered[names[0]]
    actual = _cube(names[0], whole, "actual")
    forecasts = np.stack([_cube(name, ordered[name], "forecast") for name in names])
    year_of_day = whole.unique("day", keep="first").sort("day")["fy"].to_numpy()
    judged_years = sorted(ordered[BASELINE]["fy"].unique())
    of_year = {year: year_of_day == year for year in np.unique(year_of_day)}
    judged = year_of_day >= judged_years[0]

    recent = recent_weights(forecasts, actual)
    fitted = _weights_by_year(judged_years, of_year, forecasts, actual)
    by_day = np.zeros(recent.shape)
    for year, weights in fitted.items():
        by_day[:, of_year[year]] = weights[:, None, :]
    combined = {
        MEAN: forecasts.mean(axis=0),
        MEDIAN: np.median(forecasts, axis=0),
        RECENT: weighted(forecasts, recent),
        FITTED: weighted(forecasts, by_day),
    }
    columns = {
        **dict(zip(names, forecasts, strict=True)),
        **combined,
    }
    frame = ordered[BASELINE].with_columns(
        ordered[PROPHET]["forecast"].alias(PROPHET),
        *(pl.Series(name, cube[judged].ravel()) for name, cube in columns.items()),
    )
    return Comparison(
        frame,
        _weight_table(names, fitted),
        _weight_table(
            names,
            {year: recent[:, of_year[year]].mean(axis=1) for year in judged_years},
        ),
    )


def _weight_table(
    names: Sequence[str], by_year: Mapping[int, np.ndarray]
) -> pl.DataFrame:
    return pl.DataFrame(
        [
            {"fy": year, "model": name, "h": horizon, "weight": float(value)}
            for year, weights in by_year.items()
            for name, row in zip(names, weights, strict=True)
            for horizon, value in zip(HORIZONS, row, strict=True)
        ]
    )


def _day_ahead(frame: pl.DataFrame) -> pl.DataFrame:
    return frame.filter(pl.col("h") == 1)


def holds_every_slot(frame: pl.DataFrame, period: tuple[date, date]) -> bool:
    """Whether the rows cover every half-hour of ``period`` and nothing else."""
    slots = frame.select("day", "slot").unique()
    days = (period[1] - period[0]).days + 1
    return (
        (slots["day"].min(), slots["day"].max()) == period
        and slots["slot"].is_between(1, SLOTS).all()
        and slots.height == days * SLOTS
    )


def is_adopted(
    frame: pl.DataFrame, period: tuple[date, date] = JUDGED_PERIOD
) -> bool | None:
    """The rule fixed before the results: one day ahead, better in every year.

    The plain average of the five against the stage 4b model. None unless the
    frame holds every half-hour of ``period`` and nothing else.
    """
    scored = _day_ahead(frame)
    if not holds_every_slot(scored, period):
        return None
    table = error_table(scored, "fy", (MEAN, CANDIDATE))
    better = pl.col(f"mae_{MEAN}") < pl.col(f"mae_{CANDIDATE}")
    return bool(table.select(better.all()).item())


def check_baseline(frame: pl.DataFrame) -> None:
    """Stop unless the model to beat scores what stage 4b reported for it."""
    table = error_table(_day_ahead(frame), "fy", (CANDIDATE,))
    found = dict(table.select("fy", f"mae_{CANDIDATE}").iter_rows())
    for year, expected in BASELINE_ERRORS.items():
        if abs(found[year] - expected) > ROUNDING:
            raise ValueError(
                f"the stage 4b model scores {found[year]:.4f} in {year}, "
                f"not {expected}: it is not the model of the design"
            )


def _maes(frame: pl.DataFrame, by: Sequence[str]) -> pl.DataFrame:
    """One row per method, one column per value of ``by``."""
    table = error_table(frame, list(by), METHODS).select(
        pl.concat_str(
            [pl.col(name).cast(pl.String) for name in by], separator=" "
        ).alias("group"),
        *(pl.col(f"mae_{name}").alias(name) for name in METHODS),
    )
    return table.transpose(
        include_header=True, header_name="method", column_names="group"
    )


def _gains(frame: pl.DataFrame, pairs: Sequence[tuple[str, str]]) -> pl.DataFrame:
    rows = []
    for (year, horizon), part in frame.sort("fy", "h").group_by(
        ["fy", "h"], maintain_order=True
    ):
        for reference, method in pairs:
            gain, low, high = gain_interval(part, reference, method)
            rows.append(
                {
                    "fy": year,
                    "h": horizon,
                    "step": f"{reference} -> {method}",
                    "gain": gain,
                    "low": low,
                    "high": high,
                }
            )
    return pl.DataFrame(rows).sort("step", "h", "fy")


def _confidence_sets(frame: pl.DataFrame) -> pl.DataFrame:
    """Per fiscal year, so that the dearer one does not decide for both."""
    tables = []
    for (year,), part in _day_ahead(frame).group_by(["fy"]):
        daily = (
            part.group_by("day")
            .agg((pl.col(name) - pl.col("actual")).abs().mean() for name in METHODS)
            .sort("day")
        )
        losses = {name: daily[name].to_numpy() for name in METHODS}
        tables.append(confidence_set(losses).with_columns(pl.lit(year).alias("fy")))
    return pl.concat(tables).sort("fy", "mae")


def _error_correlation(frame: pl.DataFrame) -> np.ndarray:
    """Rank correlation of the day-ahead errors, by year and averaged."""
    parts = []
    for _, part in _day_ahead(frame).group_by("fy"):
        ranks = part.select(
            (pl.col(name) - pl.col("actual")).rank() for name in MEMBERS
        )
        parts.append(np.corrcoef(ranks.to_numpy(), rowvar=False))
    return np.mean(parts, axis=0)


def _averages(frame: pl.DataFrame) -> pl.DataFrame:
    names = tuple(MEMBERS)
    tables = []
    for (year,), part in _day_ahead(frame).group_by(["fy"]):
        forecasts = part.select(names).to_numpy().T
        table = every_average(names, forecasts, part["actual"].to_numpy())
        tables.append(table.with_columns(pl.lit(year).alias("fy")))
    return pl.concat(tables).sort("fy", "mae")


def _from_details(details: Mapping[str, Details]) -> tuple[pl.DataFrame, pl.DataFrame]:
    """What each model chose per year, and what its inputs are worth."""
    settings, worth = [], []
    for name in MEMBERS:
        for year, detail in details[name].items():
            error = min(score for _, score in detail["practice"])
            settings.append(
                {
                    "model": name,
                    "fy": int(year),
                    "practice_mae": error,
                    "setting": str(detail["setting"]),
                }
            )
            if "importance" in detail:
                worth.append({"model": name, "fy": int(year), **detail["importance"]})
    return pl.DataFrame(settings), pl.DataFrame(worth)


def _format(title: str, table: pl.DataFrame) -> str:
    with pl.Config(
        tbl_rows=100,
        tbl_cols=30,
        tbl_width_chars=260,
        fmt_str_lengths=120,
        fmt_table_cell_list_len=6,
        float_precision=3,
    ):
        return f"## {title}\n{table}"


def _verdict(adopted: bool | None, period: tuple[date, date]) -> str:
    if adopted is None:
        return f"adopted: undecided, the rule is for {period[0]} to {period[1]}"
    return f"adopted: {'yes' if adopted else 'no'}"


def run_compare_models(
    folder: Path,
    until: date,
    out_dir: Path,
    period: tuple[date, date] = JUDGED_PERIOD,
) -> str:
    """Judge first, then describe. Returns the tables as text."""
    runs, details = read_runs(folder, until)
    if until == JUDGED_PERIOD[1]:
        check_baseline(runs[BASELINE])
    compared = compare_forecasts(runs)
    frame = compared.frame
    verdict = _verdict(is_adopted(frame, period), period)

    day_ahead = with_spikes(_day_ahead(frame)).with_columns(
        season_expr("day"),
        ((pl.col("slot") - 1) // SLOTS_IN_BLOCK * 3).alias("from_hour"),
    )
    kept = _confidence_sets(frame)
    averages = _averages(frame)
    correlation = _error_correlation(frame)
    settings, worth = _from_details(details)
    by_hour = error_table(day_ahead, ["fy", "from_hour"], METHODS)
    shown = f"{frame['day'].min()}〜{frame['day'].max()}"
    with style():
        plot_model_errors(kept, shown, out_dir / "19_model_errors.png")
        plot_model_hours(by_hour, shown, out_dir / "20_model_hours.png")
        plot_model_correlation(
            tuple(MEMBERS), correlation, shown, out_dir / "21_model_correlation.png"
        )
        plot_every_average(averages, kept, shown, out_dir / "22_every_average.png")

    against = [(CANDIDATE, name) for name in (*MEMBERS, *COMBINATIONS)]
    between = [(MEAN, name) for name in COMBINATIONS if name != MEAN]
    return "\n\n".join(
        [
            f"{shown}, yen per kWh",
            verdict,
            _format("day ahead", _maes(day_ahead, ["fy"])),
            _format("by days ahead", _maes(frame, ["fy", "h"])),
            _format("gain day ahead, 95%", _gains(_day_ahead(frame), against)),
            _format("gain of the average", _gains(frame, [(CANDIDATE, MEAN)])),
            _format("other ways to average", _gains(_day_ahead(frame), between)),
            _format("confidence set, 90%", kept),
            _format("day ahead by spike", _maes(day_ahead, ["fy", "spike"])),
            _format("day ahead by season", _maes(day_ahead, ["fy", "season"])),
            _format("day ahead by hour", _maes(day_ahead, ["fy", "from_hour"])),
            _format(
                "rank correlation of errors",
                pl.DataFrame(correlation, schema=list(MEMBERS)),
            ),
            _format("every average", averages),
            _format("importance: error added by another day's inputs", worth),
            _format("fitted weights", compared.fitted.filter(pl.col("h") == 1)),
            _format("recent weights", compared.recent.filter(pl.col("h") == 1)),
            _format("settings", settings),
        ]
    )
