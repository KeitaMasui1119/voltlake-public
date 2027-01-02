"""Stage 9: the tables and the three answers, by the rules fixed beforehand."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import date, timedelta
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from analysis.epf import plots
from analysis.epf.__main__ import main
from analysis.epf.backtest import METHODS, SIMPLE, write_run
from analysis.epf.data import MARKETS
from analysis.epf.report import (
    PAPER_LEAR,
    answers,
    check_published,
    error_table,
    gain_table,
    run_report,
)

DAYS = 56
USUAL = {name: 4.0 for name in METHODS} | {"fitted": 1.0}


def _run(errors: Mapping[str, float], lear: float = 2.0) -> pl.DataFrame:
    """Two short years in which every method is off by a constant."""
    actual = np.tile(np.arange(24.0), DAYS)
    columns = {**USUAL, "lear": lear, **errors}
    return pl.DataFrame(
        {
            "year": np.repeat([1, 2], DAYS * 12),
            "day": [
                date(2016, 1, 4) + timedelta(n) for n in range(DAYS) for _ in range(24)
            ],
            "hour": np.tile(np.arange(24), DAYS),
            "actual": actual,
            **{name: actual + columns[name] for name in METHODS},
        }
    )


def _runs(**changed: Mapping[str, float]) -> dict[str, pl.DataFrame]:
    return {name: _run(changed.get(name, {}), PAPER_LEAR[name]) for name in MARKETS}


def _yes(runs: Mapping[str, pl.DataFrame]) -> list[bool]:
    return [answer.yes for answer in answers(error_table(runs))]


def test_errors_are_also_given_relative_to_the_week_before() -> None:
    table = error_table(_runs())

    row = table.row(
        by_predicate=(pl.col("market") == "NP") & (pl.col("method") == "fitted"),
        named=True,
    )

    assert row["mae"] == pytest.approx(1.0)
    assert row["relative"] == pytest.approx(0.25)
    assert table.height == len(MARKETS) * len(METHODS)


def test_the_answers_are_yes_when_the_learned_weights_win_everywhere() -> None:
    assert _yes(_runs()) == [True, True, True]


@pytest.mark.parametrize("simple", SIMPLE)
def test_one_lost_market_is_enough_for_not_working_elsewhere(simple: str) -> None:
    assert _yes(_runs(DE={simple: 0.9})) == [False, True, True]


def test_three_markets_are_enough_against_the_paper() -> None:
    worse = {"fitted": 3.9}  # NP, PJM and DE have a smaller LEAR error

    assert _yes(_runs(NP=worse, PJM=worse))[1]
    assert not _yes(_runs(NP=worse, PJM=worse, DE=worse))[1]


@pytest.mark.parametrize("rival", ["mean", "current"])
def test_the_weights_have_to_beat_both_in_four_markets(rival: str) -> None:
    better = {rival: 0.5}

    assert _yes(_runs(NP=better))[2]
    assert not _yes(_runs(NP=better, FR=better))[2]


def test_a_tie_is_not_a_win() -> None:
    assert _yes(_runs(NP={"mean": 1.0}, FR={"current": 1.0})) == [True, True, False]


def test_gains_are_a_share_of_the_rivals_error() -> None:
    table = gain_table(_runs())

    row = table.row(
        by_predicate=(pl.col("market") == "BE") & (pl.col("rival") == "mean"),
        named=True,
    )

    assert row["gain"] == pytest.approx(75.0)
    assert row["low"] == pytest.approx(75.0)
    assert row["high"] == pytest.approx(75.0)


def test_the_papers_own_errors_have_to_come_out_first() -> None:
    check_published(error_table(_runs()))
    wrong = _runs()
    wrong["FR"] = _run({}, lear=PAPER_LEAR["FR"] + 0.002)

    with pytest.raises(ValueError, match="FR"):
        check_published(error_table(wrong))


@pytest.fixture
def folder(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setattr(plots.base, "FONT_FILES", (tmp_path / "none.ttc",))
    details = {
        "settings": [{"lasso": {"penalty": 0.01}}] * 2,
        "weights": [{"lasso": 0.75, "lightgbm": 0.25}] * 2,
    }
    for name, frame in _runs().items():
        write_run(frame, details, tmp_path / "runs", name)
    return tmp_path


def test_the_report_has_the_answers_and_the_charts(folder: Path) -> None:
    text = run_report(folder / "runs", folder / "img")

    assert "yes  " in text
    assert "0.750" in text
    assert sorted(path.name for path in (folder / "img").iterdir()) == [
        "1_errors.png",
        "2_gains.png",
    ]


def test_the_command_prints_the_report(
    folder: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    main(["report", "--runs", str(folder / "runs"), "--out", str(folder / "img")])

    assert "LEAR" in capsys.readouterr().out


def test_the_command_runs_only_the_asked_markets(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    asked = []
    monkeypatch.setattr(
        "analysis.epf.__main__.read_market", lambda folder, name: asked.append(name)
    )
    monkeypatch.setattr(
        "analysis.epf.__main__.run_market",
        lambda market: (_run({}), {"settings": [], "weights": []}),
    )

    main(["backtest", "--markets", "NP", "DE", "--runs", str(tmp_path)])

    assert asked == ["NP", "DE"]
    assert (tmp_path / "DE.parquet").exists()
