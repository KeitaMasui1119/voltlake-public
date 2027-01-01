"""Stage 8's last question: does the fitted average beat the stage 4b model?

The rule, the days and the errors to reproduce first were fixed in
docs/design/jepx-model-ensemble.md before any forecast error of these days was
computed. They are scored once, on or after 2027-04-01.
"""

from __future__ import annotations

import math
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, datetime
from enum import StrEnum
from pathlib import Path

import polars as pl

from analysis.jepx.forecast import error_table
from analysis.jepx.forecast_areas import RESERVED_FROM
from analysis.jepx.forecast_weather import CANDIDATE, SIMPLE_METHODS, gain_interval
from analysis.jepx.models_backtest import read_runs
from analysis.jepx.models_report import (
    FITTED,
    MEAN,
    ROUNDING,
    compare_forecasts,
    holds_every_slot,
)
from common.timezones import JST

# Only the first two are judged; the others are printed beside them.
SHOWN = (CANDIDATE, FITTED, "lasso", MEAN, *SIMPLE_METHODS)


@dataclass(frozen=True)
class CheckPlan:
    """The days to judge, and the errors to find again before looking at them."""

    reproduced: tuple[date, date]
    errors: Mapping[str, float]
    reserved: tuple[date, date]
    not_before: date


PLAN = CheckPlan(
    reproduced=(date(2026, 4, 1), date(2026, 12, 5)),
    errors={CANDIDATE: 2.926, FITTED: 2.670},
    reserved=(RESERVED_FROM, date(2027, 3, 31)),
    not_before=date(2027, 4, 1),
)


class Decision(StrEnum):
    SWITCH = f"switch to {FITTED}"
    UNDECIDED = f"undecided, keep {CANDIDATE}"
    KEEP = f"keep {CANDIDATE}"


@dataclass(frozen=True)
class Verdict:
    """How much the fitted average lowers the error, with its 95% interval."""

    decision: Decision
    gain: float
    low: float
    high: float
    left_out: tuple[date, ...]


def today() -> date:
    return datetime.now(JST).date()


def _within(frame: pl.DataFrame, period: tuple[date, date]) -> pl.DataFrame:
    return frame.filter(pl.col("day").is_between(*period))


def _whole_day_ahead(frame: pl.DataFrame, period: tuple[date, date]) -> pl.DataFrame:
    rows = _within(frame, period).filter(pl.col("h") == 1)
    if not holds_every_slot(rows, period):
        raise ValueError(
            f"the runs do not hold every half-hour of {period[0]} to {period[1]}"
        )
    return rows


def _is_empty(column: str) -> pl.Expr:
    return pl.col(column).is_null() | pl.col(column).is_nan()


def without_unpriced_days(frame: pl.DataFrame) -> tuple[pl.DataFrame, list[date]]:
    """The rows of the days with a price in every slot, and the other days."""
    left_out = frame.filter(_is_empty("actual"))["day"].unique().sort().to_list()
    return frame.filter(~pl.col("day").is_in(left_out)), left_out


def _refuse_empty_forecasts(frame: pl.DataFrame) -> None:
    """An error of nothing is not a number, which would read as "no better"."""
    for name in (CANDIDATE, FITTED):
        days = frame.filter(_is_empty(name))["day"].unique().sort().to_list()
        if days:
            raise ValueError(f"{name} has no forecast for {_listed(days)}")


def check_reproduced(frame: pl.DataFrame, plan: CheckPlan = PLAN) -> None:
    """Stop unless both methods score what the design reports for the seen days."""
    rows = _whole_day_ahead(frame, plan.reproduced)
    for name, expected in plan.errors.items():
        found = rows.select((pl.col(name) - pl.col("actual")).abs().mean()).item()
        if not math.isclose(found, expected, rel_tol=0, abs_tol=ROUNDING):
            raise ValueError(
                f"{name} scores {found:.4f} over {plan.reproduced[0]} to "
                f"{plan.reproduced[1]}, not {expected}: find out why before "
                "looking at the reserved days"
            )


def judge(frame: pl.DataFrame, period: tuple[date, date]) -> Verdict:
    """The rule fixed beforehand: one day ahead, better, and clearly so.

    The fitted average replaces the stage 4b model only if its error is smaller
    and the 95% interval of the difference lies above 0.
    """
    priced, left_out = without_unpriced_days(_whole_day_ahead(frame, period))
    _refuse_empty_forecasts(priced)
    gain, low, high = gain_interval(priced, CANDIDATE, FITTED)
    if gain <= 0:
        decision = Decision.KEEP
    elif low > 0:
        decision = Decision.SWITCH
    else:
        decision = Decision.UNDECIDED
    return Verdict(decision, gain, low, high, tuple(left_out))


def _listed(days: list[date] | tuple[date, ...]) -> str:
    return ", ".join(str(day) for day in days) or "none"


def _format(title: str, table: pl.DataFrame) -> str:
    with pl.Config(tbl_rows=20, tbl_cols=20, tbl_width_chars=220, float_precision=3):
        return f"## {title}\n{table}"


def run_judge_models(folder: Path, plan: CheckPlan = PLAN) -> str:
    """Reproduce, then judge, then show the rest. Returns the tables as text."""
    if today() < plan.not_before:
        raise ValueError(f"the reserved days are judged once, from {plan.not_before}")
    runs, _ = read_runs(folder, plan.reserved[1])
    compared = compare_forecasts(runs)
    check_reproduced(compared.frame, plan)
    verdict = judge(compared.frame, plan.reserved)

    priced, _ = without_unpriced_days(_within(compared.frame, plan.reserved))
    errors = error_table(priced, ["h"], SHOWN).select(
        "h", *(pl.col(f"mae_{name}").alias(name) for name in SHOWN)
    )
    weights = compared.fitted.filter(
        (pl.col("h") == 1) & (pl.col("fy") == pl.col("fy").max())
    )
    first, last = plan.reserved
    return "\n\n".join(
        [
            f"{first}〜{last}, {priced['day'].n_unique()} days, yen per kWh",
            f"days left out, without a price: {_listed(verdict.left_out)}",
            f"verdict: {verdict.decision}",
            f"gain of {FITTED} over {CANDIDATE}, one day ahead: "
            f"{verdict.gain:.3f} [{verdict.low:.3f}, {verdict.high:.3f}]",
            _format("mean absolute error by days ahead", errors),
            _format("fitted weights, one day ahead", weights),
        ]
    )
