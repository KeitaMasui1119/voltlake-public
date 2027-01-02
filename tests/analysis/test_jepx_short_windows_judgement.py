"""The check of the daily LASSO on the days kept unseen. Made-up forecasts only."""

from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path

import numpy as np
import polars as pl
import pytest
from _jepx_synthetic import YEAR_DAYS, save_runs

from analysis.jepx import models_judgement, short_windows_judgement
from analysis.jepx.__main__ import main
from analysis.jepx.models import MEMBERS
from analysis.jepx.models_judgement import PLAN, CheckPlan, check_reproduced
from analysis.jepx.models_report import FITTED
from analysis.jepx.short_windows_judgement import (
    DAILY,
    DAILY_PLAN,
    beside,
    judge_daily,
    run_judge_windows,
)

CURRENT = "scaled_weather"
BEST = next(iter(MEMBERS))
RESERVED_DAYS = 116
# A short plan for the made-up runs: 35 days seen before, then 28 kept unseen.
UNTIL = date(2025, 7, 31)
UNSEEN_FROM = UNTIL - timedelta(days=27)
SHORT = CheckPlan(
    reproduced=(UNTIL - timedelta(days=YEAR_DAYS - 1), UNSEEN_FROM - timedelta(days=1)),
    errors={CURRENT: 2.0, FITTED: 1.0, DAILY: 0.5},
    reserved=(UNSEEN_FROM, UNTIL),
    not_before=UNTIL + timedelta(days=1),
)
SIZES = {BEST: 1.0, DAILY: 0.5}


def _frame(
    current: np.ndarray | float,
    fitted: np.ndarray | float,
    daily: np.ndarray | float,
    period: tuple[date, date] = PLAN.reserved,
) -> pl.DataFrame:
    """Day-ahead rows whose errors are the given sizes, one per day or for all."""
    count = (period[1] - period[0]).days + 1
    sizes = {CURRENT: current, FITTED: fitted, DAILY: daily}
    return pl.DataFrame(
        {
            "day": [period[0] + timedelta(days=i // 48) for i in range(count * 48)],
            "h": 1,
            "slot": np.tile(np.arange(1, 49), count),
            "actual": 10.0,
        }
    ).with_columns(
        pl.Series(
            name,
            10.0 + np.repeat(np.broadcast_to(np.asarray(size, dtype=float), count), 48),
        )
        for name, size in sizes.items()
    )


def _blank(frame: pl.DataFrame, column: str, day: date) -> pl.DataFrame:
    return frame.with_columns(
        pl.when((pl.col("day") == day) & (pl.col("slot") == 7))
        .then(float("nan"))
        .otherwise(pl.col(column))
        .alias(column)
    )


# Better by 4 yen one week and worse by 3 the next: ahead, but not clearly.
UNEVEN = np.where(np.arange(RESERVED_DAYS) // 7 % 2 == 0, 1.0, 8.0)


def test_the_plan_is_the_designs() -> None:
    assert DAILY == "lasso_3y"
    assert DAILY_PLAN.errors == {CURRENT: 2.926, FITTED: 2.670, DAILY: 2.534}
    assert DAILY_PLAN.reproduced == PLAN.reproduced
    assert DAILY_PLAN.reserved == PLAN.reserved
    assert DAILY_PLAN.not_before == date(2027, 4, 1)


@pytest.mark.parametrize(
    ("current", "fitted", "daily", "clear", "closer"),
    [
        (3.0, 2.6, 2.5, True, True),
        (3.0, 2.4, 2.5, True, False),
        (3.0, 2.5, 2.5, True, False),
        (5.0, 6.0, UNEVEN, False, True),
        (5.0, 1.0, UNEVEN, False, False),
        (2.5, 3.0, 2.5, False, True),
        (2.4, 3.0, 2.5, False, True),
    ],
    ids=[
        "both",
        "behind the fitted average",
        "level with the fitted average",
        "within chance of the current model",
        "neither",
        "level with the current model",
        "behind the current model",
    ],
)
def test_both_conditions_have_to_hold(
    current: float, fitted: float, daily: np.ndarray | float, clear: bool, closer: bool
) -> None:
    verdict = judge_daily(_frame(current, fitted, daily), PLAN.reserved)

    assert (verdict.clear, verdict.closer) == (clear, closer)
    assert verdict.passed is (clear and closer)


def test_an_interval_that_starts_at_zero_is_not_clear(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        short_windows_judgement, "gain_interval", lambda *_: (0.2, 0.0, 0.4)
    )

    verdict = judge_daily(_frame(3.0, 2.6, 2.5), PLAN.reserved)

    assert verdict.closer
    assert not verdict.clear


def test_a_win_over_the_fitted_average_need_not_be_clear() -> None:
    verdict = judge_daily(_frame(20.0, 5.0, UNEVEN), PLAN.reserved)

    gain, low, _ = verdict.over_fitted
    assert gain > 0 > low
    assert verdict.passed


def test_only_the_day_ahead_and_the_reserved_days_decide() -> None:
    before = _frame(0.0, 0.0, 50.0, PLAN.reproduced)
    two_ahead = _frame(0.0, 0.0, 50.0).with_columns(h=pl.lit(2, pl.Int32))
    frame = pl.concat([before, _frame(3.0, 2.6, 2.5), two_ahead])

    assert judge_daily(frame, PLAN.reserved).passed


def test_a_day_without_a_price_is_left_out_of_all_three() -> None:
    gone = date(2027, 1, 15)
    frame = _frame(3.0, 2.6, 2.5).with_columns(
        # Were the day kept, its other half-hours would turn the verdict round.
        pl.when(pl.col("day") == gone).then(900.0).otherwise(pl.col(DAILY)).alias(DAILY)
    )

    verdict = judge_daily(_blank(frame, "actual", gone), PLAN.reserved)

    assert verdict.over_current[0] == pytest.approx(0.5)
    assert verdict.over_fitted[0] == pytest.approx(0.1)


def test_a_forecast_that_is_not_there_stops_the_verdict() -> None:
    frame = _blank(_frame(3.0, 2.6, 2.5), DAILY, date(2027, 1, 15))

    with pytest.raises(ValueError, match=rf"{DAILY}.*2027-01-15"):
        judge_daily(frame, PLAN.reserved)


def test_rows_that_are_not_there_stop_the_verdict() -> None:
    frame = _frame(3.0, 2.6, 2.5).filter(pl.col("day") != date(2027, 1, 15))

    with pytest.raises(ValueError, match="every half-hour"):
        judge_daily(frame, PLAN.reserved)


@pytest.mark.parametrize(
    ("errors", "wrong"),
    [
        ((2.93, 2.670, 2.534), CURRENT),
        ((2.926, 2.68, 2.534), FITTED),
        ((2.926, 2.670, 2.54), DAILY),
    ],
)
def test_each_of_the_three_errors_has_to_be_found_again(
    errors: tuple[float, float, float], wrong: str
) -> None:
    with pytest.raises(ValueError, match=wrong):
        check_reproduced(_frame(*errors, period=PLAN.reproduced), DAILY_PLAN)


def _window(frame: pl.DataFrame) -> pl.DataFrame:
    return frame.select("day", "slot", "actual", forecast=pl.col(DAILY))


def test_a_window_is_put_beside_the_same_half_hours() -> None:
    frame = _frame(3.0, 2.6, 2.5)
    window = _window(frame).with_columns(forecast=pl.int_range(pl.len()) * 1.0)

    found = beside(frame.drop(DAILY), {DAILY: window.reverse()})

    assert found[DAILY].to_list() == window["forecast"].to_list()


def test_a_window_with_another_price_or_no_row_is_refused() -> None:
    frame = _frame(3.0, 2.6, 2.5)
    gone = pl.col("day") == date(2027, 1, 15)
    window = _window(frame)
    other = window.with_columns(
        pl.when(gone).then(11.0).otherwise(pl.col("actual")).alias("actual")
    )

    for wrong in (other, window.filter(~gone)):
        with pytest.raises(ValueError, match=rf"{DAILY}.*2027-01-15"):
            beside(frame.drop(DAILY), {DAILY: wrong})


def _judge(folder: Path, monkeypatch: pytest.MonkeyPatch) -> str:
    monkeypatch.setattr(short_windows_judgement, "today", lambda: SHORT.not_before)
    return run_judge_windows(folder, SHORT)


def test_the_report_gives_stage_eights_verdict_and_then_this_one(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    save_runs(tmp_path, UNTIL, SIZES)

    report = _judge(tmp_path, monkeypatch)

    assert f"{UNSEEN_FROM}〜{UNTIL}, 28 days" in report
    first = report.index("stage 8's verdict, unchanged: switch to fitted")
    assert first < report.index(f"{DAILY}: pass")
    assert f"day-ahead model from here: {DAILY}" in report
    for name in (CURRENT, FITTED, DAILY, "lasso", "lasso_3y_once"):
        assert name in report


def test_without_a_pass_stage_eights_verdict_stands(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    save_runs(tmp_path, UNTIL, {BEST: 1.0, DAILY: 1.5})
    plan = CheckPlan(
        SHORT.reproduced, {**SHORT.errors, DAILY: 1.5}, SHORT.reserved, SHORT.not_before
    )
    monkeypatch.setattr(short_windows_judgement, "today", lambda: SHORT.not_before)

    report = run_judge_windows(tmp_path, plan)

    assert f"{DAILY}: no pass" in report
    assert f"day-ahead model from here: {FITTED}" in report


def test_nothing_of_the_unseen_days_is_judged_when_not_reproduced(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    save_runs(tmp_path, UNTIL, {**SIZES, DAILY: 0.6})
    judged: list[object] = []
    for name in ("judge", "judge_daily"):
        monkeypatch.setattr(
            short_windows_judgement, name, lambda *args: judged.append(args)
        )

    with pytest.raises(ValueError, match=DAILY):
        _judge(tmp_path, monkeypatch)
    assert judged == []


@pytest.mark.parametrize("name", [DAILY, "lasso_3y_once", "lasso"])
@pytest.mark.parametrize("day", [UNTIL, SHORT.reproduced[0]], ids=["unseen", "seen"])
@pytest.mark.parametrize("empty", [None, float("nan")], ids=["null", "nan"])
def test_an_empty_forecast_of_any_shown_method_stops_everything(
    name: str,
    day: date,
    empty: float | None,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    save_runs(tmp_path, UNTIL, SIZES)
    path = tmp_path / f"{name}_{UNTIL}.parquet"
    blank = (pl.col("day") == day) & (pl.col("slot") == 7) & (pl.col("h") == 1)
    pl.read_parquet(path).with_columns(
        pl.when(blank)
        .then(pl.lit(empty, dtype=pl.Float64))
        .otherwise(pl.col("forecast"))
        .alias("forecast")
    ).write_parquet(path)
    judged: list[object] = []
    monkeypatch.setattr(
        short_windows_judgement, "judge", lambda *args: judged.append(args)
    )

    with pytest.raises(ValueError, match=rf"{name} has no forecast for {day}"):
        _judge(tmp_path, monkeypatch)
    assert judged == []


def test_a_window_not_run_says_how_to_run_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    save_runs(tmp_path, UNTIL, SIZES)
    (tmp_path / f"{DAILY}_{UNTIL}.parquet").unlink()

    with pytest.raises(FileNotFoundError, match=rf"{DAILY}.*backtest-windows"):
        _judge(tmp_path, monkeypatch)


def test_the_windows_not_needed_may_be_missing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    save_runs(tmp_path, UNTIL, SIZES)
    for name in ("lasso_56", "lasso_84", "lasso_all"):
        (tmp_path / f"{name}_{UNTIL}.parquet").unlink()

    assert "pass" in _judge(tmp_path, monkeypatch)


def test_the_command_refuses_to_judge_before_april(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(short_windows_judgement, "today", lambda: date(2027, 3, 31))

    with pytest.raises(ValueError, match="2027-04-01"):
        main(["judge-windows", "--forecasts", str(tmp_path)])


def test_the_command_reads_only_the_runs_through_the_last_reserved_day(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(short_windows_judgement, "today", lambda: date(2027, 4, 1))

    with pytest.raises(FileNotFoundError, match="2027-03-31"):
        main(["judge-windows", "--forecasts", str(tmp_path)])


@pytest.mark.parametrize(
    ("now", "until", "runs"),
    [
        (date(2027, 3, 31), "2027-03-31", False),
        (date(2027, 4, 1), "2027-03-31", True),
        (date(2027, 4, 1), "2027-03-30", False),
        (date(2027, 4, 1), "2026-12-06", False),
        (date(2027, 4, 2), "2027-04-01", False),
        (date(2027, 1, 3), "2026-12-05", True),
    ],
)
def test_the_forecasts_of_unseen_days_wait_for_the_check(
    now: date, until: str, runs: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    class Reached(Exception):
        pass

    def reached(*_: object) -> None:
        raise Reached

    monkeypatch.setattr(short_windows_judgement, "today", lambda: now)
    monkeypatch.setattr("analysis.jepx.__main__.read_prices", reached)

    with pytest.raises(Reached if runs else ValueError):
        main(["backtest-windows", "--until", until])


def test_the_comparison_never_takes_the_unseen_days(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(short_windows_judgement, "today", lambda: date(2027, 4, 1))
    monkeypatch.setattr(models_judgement, "today", lambda: date(2027, 4, 1))

    with pytest.raises(ValueError, match="2026-12-06"):
        main(["compare-windows", "--until", "2027-03-31"])
