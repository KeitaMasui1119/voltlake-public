"""Stage 10: what the short windows add to stage 8's fitted average.

The rule of ``judge()`` was fixed in docs/design/jepx-short-windows.md before any
error of the added forecasts. It names a candidate for a later check on unseen
days; it does not change the one planned for April 2027.
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import numpy as np
import polars as pl

from analysis.jepx.ensemble import fitted_weights, weighted
from analysis.jepx.forecast import SLOTS, error_table
from analysis.jepx.forecast_weather import CANDIDATE, gain_interval
from analysis.jepx.models import MEMBERS
from analysis.jepx.models_backtest import _path, read_runs
from analysis.jepx.models_report import (
    FITTED,
    JUDGED_PERIOD,
    ROUNDING,
    compare_forecasts,
    holds_every_slot,
)
from analysis.jepx.plots import style
from analysis.jepx.plots_models import plot_short_windows
from analysis.jepx.short_windows import ADDED, ONCE_A_YEAR, SAVED, WINDOWS

FIVE, SHORT, DAILY, WINDOW_MEAN = FITTED, "fitted_short", "fitted_daily", "window_mean"
# What each mix averages with weights learned on the year before.
MIXES: Mapping[str, tuple[str, ...]] = {
    SHORT: (*MEMBERS, *ADDED),
    DAILY: (*MEMBERS, "lasso_all"),
}
METHODS = (CANDIDATE, "lasso", *ONCE_A_YEAR, *WINDOWS, WINDOW_MEAN, FIVE, DAILY, SHORT)
# Each new forecast, and the one it has to be closer than.
GAINS = (
    (FIVE, SHORT),
    (FIVE, DAILY),
    (DAILY, SHORT),
    (FIVE, WINDOW_MEAN),
    ("lasso", "lasso_all"),
    ("lasso", "lasso_3y_once"),
    ("lasso_3y_once", "lasso_3y"),
)
# The day-ahead errors of the fitted average of five that stage 8 reported.
SEEN_ERRORS: Mapping[int, float] = {2025: 1.227, 2026: 2.670}
KEYS = ("day", "slot")


@dataclass(frozen=True)
class Comparison:
    """Every method on the judged days, one day ahead, and the mixes' weights."""

    frame: pl.DataFrame
    weights: pl.DataFrame
    settings: str


@dataclass(frozen=True)
class Verdict:
    """Per year, how much the short windows lower the error, with the interval."""

    gains: Mapping[int, tuple[float, float, float]]

    @property
    def better(self) -> bool:
        return all(gain > 0 for gain, _, _ in self.gains.values())

    @property
    def clear(self) -> bool:
        return self.better and all(low > 0 for _, low, _ in self.gains.values())

    def __str__(self) -> str:
        if not self.better:
            return "no"
        return "yes, clearly better" if self.clear else "yes, but within chance"


def read_windows(
    folder: Path, until: date, names: Iterable[str] = SAVED
) -> tuple[dict[str, pl.DataFrame], dict[str, str]]:
    """The saved runs, and for each a line with the penalty of every year."""
    paths = {name: _path(folder, name, until) for name in names}
    missing = [name for name, path in paths.items() if not path.exists()]
    if missing:
        raise FileNotFoundError(
            f"no run through {until} for {', '.join(missing)}; run backtest-windows"
        )
    frames = {name: pl.read_parquet(path) for name, path in paths.items()}
    settings = {
        name: json.loads(path.with_suffix(".json").read_text())
        for name, path in paths.items()
    }
    lines = {
        name: ", ".join(
            f"FY{year} {chosen['setting']['penalty']:.5f}"
            for year, chosen in details.items()
        )
        for name, details in settings.items()
    }
    return frames, lines


def _side_by_side(runs: Mapping[str, pl.DataFrame]) -> pl.DataFrame:
    """Day-ahead forecasts in a column per model, from the year before the judged."""
    first, *others = (
        (name, frame.filter(pl.col("h") == 1).sort(*KEYS))
        for name, frame in runs.items()
    )
    wide = first[1].rename({"forecast": first[0]})
    for name, frame in others:
        if not frame.select(KEYS).equals(wide.select(KEYS)):
            raise ValueError(f"{name} covers other half-hours than {first[0]}")
        wide = wide.with_columns(frame["forecast"].alias(name))
    return wide


def _cubes(wide: pl.DataFrame, names: Sequence[str]) -> tuple[np.ndarray, np.ndarray]:
    """Forecasts (models, days, 1, slots) and prices (days, 1, slots)."""
    shape = (-1, 1, SLOTS)
    forecasts = np.stack([wide[name].to_numpy().reshape(shape) for name in names])
    return forecasts, wide["actual"].to_numpy().reshape(shape)


def _mixed(
    wide: pl.DataFrame, names: Sequence[str], years: Sequence[int]
) -> tuple[np.ndarray, dict[int, np.ndarray]]:
    """The mix over ``years``, each with weights learned on the year before."""
    mixed, weights = [], {}
    for year in years:
        before, asked = (wide.filter(pl.col("fy") == y) for y in (year - 1, year))
        weights[year] = fitted_weights(*_cubes(before, names))
        mixed.append(weighted(_cubes(asked, names)[0], weights[year]).ravel())
    return np.concatenate(mixed), weights


def day_ahead_of(runs: Mapping[str, pl.DataFrame]) -> pl.DataFrame:
    """Stage 8's own comparison of its models and averages, one day ahead."""
    return compare_forecasts(runs).frame.filter(pl.col("h") == 1).sort(*KEYS)


def compare_windows(
    folder: Path, until: date, runs: Mapping[str, pl.DataFrame], seen: pl.DataFrame
) -> Comparison:
    """Add the windows, and the mixes that hold them, to what stage 8 compared."""
    windows, settings = read_windows(folder, until)
    wide = _side_by_side({**{name: runs[name] for name in MEMBERS}, **windows})
    years = sorted(seen["fy"].unique())
    judged = wide.filter(pl.col("fy").is_in(years))

    columns, table = [], []
    for mix, names in MIXES.items():
        values, by_year = _mixed(wide, names, years)
        columns.append(pl.Series(mix, values))
        table += [
            {"mix": mix, "fy": year, "model": name, "weight": float(weight)}
            for year, weights in by_year.items()
            for name, weight in zip(names, weights[:, 0], strict=True)
        ]
    frame = judged.with_columns(
        seen[CANDIDATE],
        seen[FIVE],
        pl.mean_horizontal(*WINDOWS).alias(WINDOW_MEAN),
        *columns,
    )
    lines = [f"{name}: {line}" for name, line in settings.items()]
    return Comparison(frame, pl.DataFrame(table), "\n".join(lines))


def check_seen(frame: pl.DataFrame, seen: Mapping[int, float]) -> None:
    """Stop unless the average of five scores what stage 8 reported for it."""
    table = error_table(frame, "fy", (FIVE,))
    found = dict(table.select("fy", f"mae_{FIVE}").iter_rows())
    for year, expected in seen.items():
        if abs(found[year] - expected) > ROUNDING:
            raise ValueError(
                f"{FIVE} scores {found[year]:.4f} in {year}, not {expected}: "
                "it is not the average of stage 8"
            )


def judge(frame: pl.DataFrame) -> Verdict:
    """The rule fixed beforehand: with the short windows, better in every year."""
    return Verdict(
        {
            year: gain_interval(frame.filter(pl.col("fy") == year), FIVE, SHORT)
            for year in sorted(frame["fy"].unique())
        }
    )


def _gain_table(frame: pl.DataFrame) -> pl.DataFrame:
    rows = []
    for reference, method in GAINS:
        for year in sorted(frame["fy"].unique()):
            part = frame.filter(pl.col("fy") == year)
            gain, low, high = gain_interval(part, reference, method)
            step = f"{reference} -> {method}"
            rows.append(
                {"step": step, "fy": year, "gain": gain, "low": low, "high": high}
            )
    return pl.DataFrame(rows)


def _format(title: str, table: pl.DataFrame) -> str:
    with pl.Config(tbl_rows=60, tbl_cols=20, tbl_width_chars=200, float_precision=3):
        return f"## {title}\n{table}"


def run_compare_windows(
    folder: Path,
    until: date,
    out: Path,
    seen: Mapping[int, float] = SEEN_ERRORS,
    period: tuple[date, date] = JUDGED_PERIOD,
) -> str:
    """Find stage 8's errors again, then judge. Returns the tables as text."""
    runs, _ = read_runs(folder, until)
    known = day_ahead_of(runs)
    if not holds_every_slot(known, period):
        raise ValueError(f"not every half-hour of {period[0]} to {period[1]} is there")
    check_seen(known, seen)

    compared = compare_windows(folder, until, runs, known)
    frame = compared.frame
    verdict = judge(frame)

    errors = (
        error_table(frame, "fy", METHODS)
        .select("fy", *(pl.col(f"mae_{name}").alias(name) for name in METHODS))
        .unpivot(index="fy", variable_name="method", value_name="mae")
    )
    with style():
        plot_short_windows(
            errors, f"{period[0]}〜{period[1]}", out / "23_short_windows.png"
        )
    return "\n\n".join(
        [
            f"{period[0]}〜{period[1]}, one day ahead, yen per kWh",
            f"do the short windows help: {verdict}",
            _format(
                "mean absolute error",
                errors.pivot(on="fy", index="method", values="mae"),
            ),
            _format("gain, with a 95% interval", _gain_table(frame)),
            _format(
                "weights learned on the year before",
                compared.weights.select(
                    "model", "weight", mix=pl.format("{} FY{}", "mix", "fy")
                ).pivot(on="mix", index="model", values="weight"),
            ),
            f"## penalties chosen on the year before\n{compared.settings}",
        ]
    )
