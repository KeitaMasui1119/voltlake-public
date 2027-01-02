"""Stage 10's last question: is the LASSO learned every day really better?

It was found on years already looked at many times, so it is checked once on the
days kept unseen, after stage 8's own check, whose verdict it does not change. The
rule was fixed in docs/design/jepx-daily-lasso-check.md before any forecast error
of these days was computed.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, replace
from datetime import date
from pathlib import Path

import polars as pl

from analysis.jepx.forecast import error_table
from analysis.jepx.forecast_areas import RESERVED_FROM
from analysis.jepx.forecast_weather import CANDIDATE, gain_interval
from analysis.jepx.models_backtest import read_runs
from analysis.jepx.models_judgement import (
    PLAN,
    CheckPlan,
    Decision,
    _format,
    _is_empty,
    _listed,
    _whole_day_ahead,
    _within,
    check_reproduced,
    judge,
    today,
    without_unpriced_days,
)
from analysis.jepx.models_report import FITTED, compare_forecasts
from analysis.jepx.short_windows_report import KEYS, read_windows

DAILY, ONCE = "lasso_3y", "lasso_3y_once"
DAILY_PLAN = replace(PLAN, errors={**PLAN.errors, DAILY: 2.534})
# Only the first three are judged; the others are printed beside them.
SHOWN = (CANDIDATE, FITTED, DAILY, "lasso", ONCE)


@dataclass(frozen=True)
class DailyVerdict:
    """How much the daily LASSO lowers each error, with the 95% interval."""

    over_current: tuple[float, float, float]
    over_fitted: tuple[float, float, float]

    @property
    def clear(self) -> bool:
        gain, low, _ = self.over_current
        return gain > 0 and low > 0

    @property
    def closer(self) -> bool:
        return self.over_fitted[0] > 0

    @property
    def passed(self) -> bool:
        return self.clear and self.closer


def refuse_unseen_days(until: date, *, for_the_check: bool) -> None:
    """Days kept unseen are forecast only for the check, whole, and from its day on."""
    if until < RESERVED_FROM:
        return
    due = today() >= DAILY_PLAN.not_before and until == DAILY_PLAN.reserved[1]
    if not (for_the_check and due):
        raise ValueError(
            f"{RESERVED_FROM} and later is kept for the check of "
            f"{DAILY_PLAN.not_before}: backtest-windows takes --until "
            f"{DAILY_PLAN.reserved[1]} from that day on, and nothing else does"
        )


def beside(frame: pl.DataFrame, windows: Mapping[str, pl.DataFrame]) -> pl.DataFrame:
    """Stage 8's day-ahead rows, with each window's forecast in its own column."""
    rows = frame.filter(pl.col("h") == 1).sort(*KEYS)
    for name, run in windows.items():
        theirs = run.select(
            *KEYS, pl.col("actual").alias("their_price"), pl.col("forecast").alias(name)
        )
        rows = rows.join(
            theirs, on=KEYS, how="left", validate="1:1", maintain_order="left"
        )
        other = rows.filter(pl.col("actual").ne_missing(pl.col("their_price")))
        if other.height:
            days = other["day"].unique().sort().to_list()
            raise ValueError(
                f"{name} has no row, or another price than stage 8's runs, "
                f"for {_listed(days)}"
            )
        rows = rows.drop("their_price")
    return rows


def _refuse_empty(priced: pl.DataFrame, names: Iterable[str]) -> None:
    """A mean skips what is not there, so an error could look right without it."""
    empty = {
        name: priced.filter(_is_empty(name))["day"].unique().sort().to_list()
        for name in names
    }
    found = [
        f"{name} has no forecast for {_listed(days)}"
        for name, days in empty.items()
        if days
    ]
    if found:
        raise ValueError("; ".join(found))


def judge_daily(frame: pl.DataFrame, period: tuple[date, date]) -> DailyVerdict:
    """The rule fixed beforehand: clear of the current model, and closer than the
    fitted average. Days without a price are left out of all three."""
    priced, _ = without_unpriced_days(_whole_day_ahead(frame, period))
    _refuse_empty(priced, (DAILY,))
    return DailyVerdict(
        over_current=gain_interval(priced, CANDIDATE, DAILY),
        over_fitted=gain_interval(priced, FITTED, DAILY),
    )


def _condition(text: str, met: bool, gain: tuple[float, float, float]) -> str:
    size, low, high = gain
    mark = "met" if met else "not met"
    return f"- {text}: {mark}, gain {size:.3f} [{low:.3f}, {high:.3f}]"


def run_judge_windows(folder: Path, plan: CheckPlan = DAILY_PLAN) -> str:
    """Reproduce all three errors, then give both verdicts, stage 8's first."""
    if today() < plan.not_before:
        raise ValueError(f"the reserved days are judged once, from {plan.not_before}")
    first, last = plan.reserved
    runs, _ = read_runs(folder, last)
    windows, penalties = read_windows(folder, last, (DAILY, ONCE))
    frame = beside(compare_forecasts(runs).frame, windows)
    _refuse_empty(without_unpriced_days(frame)[0], SHOWN)
    check_reproduced(frame, plan)

    known = judge(frame, plan.reserved)
    verdict = judge_daily(frame, plan.reserved)
    stands = FITTED if known.decision is Decision.SWITCH else CANDIDATE
    priced, left_out = without_unpriced_days(_within(frame, plan.reserved))
    errors = error_table(priced, ["h"], SHOWN).select(
        pl.col(f"mae_{name}").alias(name) for name in SHOWN
    )
    return "\n\n".join(
        [
            f"{first}〜{last}, {priced['day'].n_unique()} days, one day ahead, "
            "yen per kWh",
            f"days left out, without a price: {_listed(left_out)}",
            f"stage 8's verdict, unchanged: {known.decision}",
            f"{DAILY}: {'pass' if verdict.passed else 'no pass'}\n"
            + _condition(
                f"clearly better than {CANDIDATE}", verdict.clear, verdict.over_current
            )
            + "\n"
            + _condition(f"closer than {FITTED}", verdict.closer, verdict.over_fitted),
            f"day-ahead model from here: {DAILY if verdict.passed else stands}",
            _format("mean absolute error", errors),
            "## penalties chosen on the year before\n"
            + "\n".join(f"{name}: {line}" for name, line in penalties.items()),
        ]
    )
