"""Stage 9's tables and its three answers.

What counts as a yes was fixed in docs/design/epf-benchmark.md before any error
on the scored years was computed.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path

import polars as pl

from analysis.epf.backtest import (
    CURRENT,
    FITTED,
    LASSO,
    LASSO_DAILY,
    MEAN,
    METHODS,
    SIMPLE,
    Details,
    read_run,
)
from analysis.epf.data import DNN, LEAR, MARKETS
from analysis.epf.plots import plot_errors, plot_gains
from analysis.jepx.forecast_weather import weekly_interval
from analysis.jepx.plots import style

# The LEAR ensemble's mean absolute error in the paper's table of ensembles.
PAPER_LEAR = {"NP": 1.738, "PJM": 3.013, "BE": 6.140, "FR": 3.980, "DE": 3.609}
ROUNDING = 0.0006
RELATIVE_TO = "naive"
# Each with the forecast it is compared to.
GAINS = (
    (FITTED, LEAR),
    (FITTED, DNN),
    (FITTED, MEAN),
    (FITTED, CURRENT),
    (LASSO_DAILY, LASSO),
)
Runs = Mapping[str, pl.DataFrame]


@dataclass(frozen=True)
class Answer:
    question: str
    wins: tuple[str, ...]
    needed: int

    @property
    def yes(self) -> bool:
        return len(self.wins) >= self.needed


def error_table(runs: Runs) -> pl.DataFrame:
    """Per market and method, the error and its share of the week-before's."""
    tables = [
        run.select((pl.col(name) - pl.col("actual")).abs().mean() for name in METHODS)
        .unpivot(variable_name="method", value_name="mae")
        .select(pl.lit(market).alias("market"), "method", "mae")
        for market, run in runs.items()
    ]
    reference = pl.col("mae").filter(pl.col("method") == RELATIVE_TO).first()
    return pl.concat(tables).with_columns(
        (pl.col("mae") / reference.over("market")).alias("relative")
    )


def _errors(table: pl.DataFrame) -> dict[str, dict[str, float]]:
    found: dict[str, dict[str, float]] = {}
    for market, method, mae in table.select("market", "method", "mae").iter_rows():
        found.setdefault(market, {})[method] = mae
    return found


def check_published(table: pl.DataFrame) -> None:
    """Stop unless the files give the error that the paper reports."""
    for market, errors in _errors(table).items():
        if abs(errors[LEAR] - PAPER_LEAR[market]) > ROUNDING:
            raise ValueError(
                f"{market}: LEAR's error is {errors[LEAR]:.3f}, "
                f"{PAPER_LEAR[market]:.3f} in the paper"
            )


def answers(table: pl.DataFrame) -> list[Answer]:
    """The learned weights against others, by the number of markets won."""
    errors = _errors(table)

    def wins(rivals: Sequence[str]) -> tuple[str, ...]:
        return tuple(
            market
            for market, error in errors.items()
            if all(error[FITTED] < error[rival] for rival in rivals)
        )

    return [
        Answer("works elsewhere: beats every simple method", wins(SIMPLE), 5),
        Answer("level with the paper: beats the LEAR ensemble", wins((LEAR,)), 3),
        Answer(
            "the weights are real: beats the plain average and the current model",
            wins((MEAN, CURRENT)),
            4,
        ),
    ]


def gain_table(runs: Runs) -> pl.DataFrame:
    """How much smaller the error is, in % of the rival's, with a 95% interval."""
    actual = pl.col("actual")
    rows = []
    for market, run in runs.items():
        for method, rival in GAINS:
            rival_error = (pl.col(rival) - actual).abs()
            daily = (
                run.group_by("day")
                .agg(
                    (rival_error - (pl.col(method) - actual).abs())
                    .mean()
                    .alias("gain"),
                    rival_error.mean().alias("rival"),
                )
                .sort("day")
            )
            share = 100 / daily["rival"].to_numpy().mean()
            gain, low, high = weekly_interval(daily["gain"].to_numpy())
            rows.append(
                {
                    "market": market,
                    "method": method,
                    "rival": rival,
                    "gain": gain * share,
                    "low": low * share,
                    "high": high * share,
                }
            )
    return pl.DataFrame(rows)


def _weights(details: Mapping[str, Details]) -> pl.DataFrame:
    return pl.DataFrame(
        [
            {"market": market, "year": year, **weights}
            for market, detail in details.items()
            for year, weights in enumerate(detail["weights"], start=1)
        ]
    )


def _settings(details: Mapping[str, Details]) -> str:
    lines = [
        f"{market} year {year} {name}: {setting}"
        for market, detail in details.items()
        for year, settings in enumerate(detail["settings"], start=1)
        for name, setting in settings.items()
    ]
    return "## settings chosen\n" + "\n".join(lines)


def _format(title: str, table: pl.DataFrame) -> str:
    with pl.Config(tbl_rows=80, tbl_cols=20, tbl_width_chars=200, float_precision=3):
        return f"## {title}\n{table}"


def _by_market(table: pl.DataFrame, value: str) -> pl.DataFrame:
    return table.pivot(on="market", index="method", values=value)


def _verdicts(found: Sequence[Answer]) -> str:
    lines = [
        f"{'yes' if answer.yes else 'no':4} {answer.question}: "
        f"{len(answer.wins)} of 5, needs {answer.needed} ({', '.join(answer.wins)})"
        for answer in found
    ]
    return "## answers\n" + "\n".join(lines)


def run_report(runs_folder: Path, out: Path) -> str:
    """Check the paper's errors, then the tables as text and two charts."""
    saved = {market: read_run(runs_folder, market) for market in MARKETS}
    runs = {market: frame for market, (frame, _) in saved.items()}
    details = {market: detail for market, (_, detail) in saved.items()}
    table = error_table(runs)
    check_published(table)
    gains = gain_table(runs)
    with style():
        plot_errors(table, out / "1_errors.png")
        plot_gains(gains.filter(pl.col("method") == FITTED), out / "2_gains.png")
    by_year = [
        _format(
            f"mean absolute error, year {year}",
            _by_market(
                error_table(
                    {
                        market: run.filter(pl.col("year") == year)
                        for market, run in runs.items()
                    }
                ),
                "mae",
            ),
        )
        for year in (1, 2)
    ]
    return "\n\n".join(
        [
            _verdicts(answers(table)),
            _format("mean absolute error, per MWh", _by_market(table, "mae")),
            _format("relative to a week before", _by_market(table, "relative")),
            _format("gain in % of the rival's error, 95% interval", gains),
            *by_year,
            _format("weights learned on the year before", _weights(details)),
            _settings(details),
        ]
    )
