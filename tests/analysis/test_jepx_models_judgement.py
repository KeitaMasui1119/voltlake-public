"""Stage 8: the one check on the days kept unseen. Made-up forecasts only."""

from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from analysis.jepx import models_judgement
from analysis.jepx.__main__ import main
from analysis.jepx.models import MEMBERS
from analysis.jepx.models_backtest import BASELINE, PROPHET, RUNS, write_run
from analysis.jepx.models_judgement import (
    PLAN,
    CheckPlan,
    Decision,
    check_reproduced,
    judge,
    run_judge_models,
    without_unpriced_days,
)
from analysis.jepx.models_report import FITTED, compare_forecasts

OLD, NEW = "scaled_weather", FITTED
RESERVED_DAYS = 116
# A short plan for the made-up runs: 35 days seen before, then 28 kept unseen.
UNTIL = date(2025, 7, 31)
YEAR_DAYS = 63
UNSEEN_FROM = UNTIL - timedelta(days=27)
SHORT = CheckPlan(
    reproduced=(UNTIL - timedelta(days=YEAR_DAYS - 1), UNSEEN_FROM - timedelta(days=1)),
    errors={OLD: 2.0, NEW: 0.5},
    reserved=(UNSEEN_FROM, UNTIL),
    not_before=UNTIL + timedelta(days=1),
)


def _day_ahead(
    period: tuple[date, date], old: np.ndarray | float, new: np.ndarray | float
) -> pl.DataFrame:
    """Day-ahead rows whose errors are the given sizes, one per day or for all."""
    count = (period[1] - period[0]).days + 1
    days = [period[0] + timedelta(days=i) for i in range(count)]

    def per_slot(size: np.ndarray | float) -> np.ndarray:
        return np.repeat(np.broadcast_to(np.asarray(size, dtype=float), count), 48)

    return pl.DataFrame(
        {
            "day": [day for day in days for _ in range(48)],
            "h": 1,
            "slot": np.tile(np.arange(1, 49), count),
            "actual": 10.0,
            OLD: 10.0 + per_slot(old),
            NEW: 10.0 - per_slot(new),
        }
    )


def test_the_plan_is_the_designs() -> None:
    assert PLAN.reproduced == (date(2026, 4, 1), date(2026, 12, 5))
    assert PLAN.reserved == (date(2026, 12, 6), date(2027, 3, 31))
    assert (PLAN.reserved[1] - PLAN.reserved[0]).days + 1 == RESERVED_DAYS
    assert PLAN.errors == {OLD: 2.926, NEW: 2.670}
    assert PLAN.not_before == date(2027, 4, 1)


def test_a_clear_win_switches() -> None:
    verdict = judge(_day_ahead(PLAN.reserved, 3.0, 2.5), PLAN.reserved)

    assert verdict.decision is Decision.SWITCH
    assert (verdict.gain, verdict.low) == pytest.approx((0.5, 0.5))


def test_a_win_that_could_be_chance_is_undecided() -> None:
    # Better by 4 yen one week and worse by 3 the next: ahead, but not clearly.
    weeks = np.arange(RESERVED_DAYS) // 7 % 2
    new = np.where(weeks == 0, 1.0, 8.0)

    verdict = judge(_day_ahead(PLAN.reserved, 5.0, new), PLAN.reserved)

    assert verdict.gain > 0 > verdict.low
    assert verdict.decision is Decision.UNDECIDED


@pytest.mark.parametrize("new", [3.0, 3.5], ids=["equal", "worse"])
def test_no_win_keeps_the_current_model(new: float) -> None:
    verdict = judge(_day_ahead(PLAN.reserved, 3.0, new), PLAN.reserved)

    assert verdict.decision is Decision.KEEP


def test_an_interval_that_starts_at_zero_does_not_switch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(models_judgement, "gain_interval", lambda *_: (0.2, 0.0, 0.4))

    verdict = judge(_day_ahead(PLAN.reserved, 3.0, 2.0), PLAN.reserved)

    assert verdict.decision is Decision.UNDECIDED


def test_only_the_day_ahead_and_the_reserved_days_decide() -> None:
    reserved = _day_ahead(PLAN.reserved, 3.0, 2.5)
    before = _day_ahead(PLAN.reproduced, 0.0, 50.0)
    two_ahead = _day_ahead(PLAN.reserved, 0.0, 50.0).with_columns(
        pl.lit(2).cast(reserved["h"].dtype).alias("h")
    )

    verdict = judge(pl.concat([before, reserved, two_ahead]), PLAN.reserved)

    assert verdict.decision is Decision.SWITCH


@pytest.mark.parametrize(
    "missing",
    [
        pl.col("day") == PLAN.reserved[0],
        pl.col("day") == PLAN.reserved[1],
        pl.col("day") == date(2027, 1, 15),
        (pl.col("day") == date(2027, 1, 15)) & (pl.col("slot") == 7),
    ],
    ids=["the first day", "the last day", "a day between", "a half-hour"],
)
def test_rows_that_are_not_there_stop_the_verdict(missing: pl.Expr) -> None:
    frame = _day_ahead(PLAN.reserved, 3.0, 2.5).filter(~missing)

    with pytest.raises(ValueError, match="every half-hour"):
        judge(frame, PLAN.reserved)


def test_another_slot_does_not_stand_in_for_a_missing_one() -> None:
    wrong = (pl.col("day") == date(2027, 1, 15)) & (pl.col("slot") == 7)
    frame = _day_ahead(PLAN.reserved, 3.0, 2.5).with_columns(
        pl.when(wrong).then(49).otherwise(pl.col("slot")).alias("slot")
    )

    with pytest.raises(ValueError, match="every half-hour"):
        judge(frame, PLAN.reserved)


@pytest.mark.parametrize("empty", [None, float("nan")], ids=["null", "nan"])
def test_a_day_without_a_price_is_left_out_of_both(empty: float | None) -> None:
    gone = date(2027, 1, 15)
    blank = (pl.col("day") == gone) & (pl.col("slot") == 7)
    frame = _day_ahead(PLAN.reserved, 3.0, 2.5).with_columns(
        pl.when(blank)
        .then(pl.lit(empty, dtype=pl.Float64))
        .otherwise(pl.col("actual"))
        .alias("actual")
    )

    priced, left_out = without_unpriced_days(frame)
    verdict = judge(frame, PLAN.reserved)

    assert left_out == [gone]
    assert priced.height == (RESERVED_DAYS - 1) * 48
    assert verdict.left_out == (gone,)
    assert verdict.gain == pytest.approx(0.5)


@pytest.mark.parametrize("name", [OLD, NEW])
def test_a_forecast_that_is_not_there_stops_the_verdict(name: str) -> None:
    frame = _day_ahead(PLAN.reserved, 3.0, 2.5).with_columns(
        pl.when(pl.col("day") == date(2027, 1, 15))
        .then(float("nan"))
        .otherwise(pl.col(name))
        .alias(name)
    )

    with pytest.raises(ValueError, match=f"{name}.*2027-01-15"):
        judge(frame, PLAN.reserved)


@pytest.mark.parametrize(
    ("old", "new", "wrong"), [(2.93, 2.670, OLD), (2.926, 2.68, NEW)]
)
def test_other_errors_than_the_designs_are_not_reproduced(
    old: float, new: float, wrong: str
) -> None:
    with pytest.raises(ValueError, match=wrong):
        check_reproduced(_day_ahead(PLAN.reproduced, old, new), PLAN)


def test_the_designs_errors_are_reproduced_within_rounding() -> None:
    check_reproduced(_day_ahead(PLAN.reproduced, 2.9264, 2.6696), PLAN)


def test_reproducing_needs_every_day_seen_before() -> None:
    frame = _day_ahead(PLAN.reproduced, 2.926, 2.670)

    with pytest.raises(ValueError, match="every half-hour"):
        check_reproduced(frame.filter(pl.col("day") > PLAN.reproduced[0]), PLAN)


def _save_runs(folder: Path, old_error: float) -> None:
    """Three made-up years of 63 days: one member off by 0.5 and the rest by 4."""
    first = UNTIL - timedelta(days=3 * YEAR_DAYS - 1)
    index = np.arange(3 * YEAR_DAYS * 7 * 48)
    rows = pl.DataFrame(
        {
            "fy": (2023 + index // (YEAR_DAYS * 7 * 48)).astype(np.int32),
            "day": [first + timedelta(days=int(i)) for i in index // (7 * 48)],
            "h": index // 48 % 7 + 1,
            "slot": index % 48 + 1,
            "actual": 10.0 + index % 5,
        }
    )
    judged = rows.filter(pl.col("fy") >= 2024)
    best = next(iter(MEMBERS))
    for name in RUNS:
        if name == BASELINE:
            others = ("naive", "avg4w", "avg7d", "persistence", "current")
            frame = judged.with_columns(
                *((pl.col("actual") + 3.0).alias(other) for other in others),
                (pl.col("actual") + old_error).alias(OLD),
            )
        else:
            size = 0.5 if name == best else 4.0
            kept = judged if name == PROPHET else rows
            frame = kept.with_columns((pl.col("actual") + size).alias("forecast"))
        write_run(frame, {}, folder, name, UNTIL)


def test_the_report_gives_the_verdict_and_every_days_ahead(tmp_path: Path) -> None:
    _save_runs(tmp_path, old_error=2.0)

    report = run_judge_models(tmp_path, SHORT)

    assert "switch to fitted" in report
    assert f"{UNSEEN_FROM}〜{UNTIL}, 28 days" in report
    assert "without a price: none" in report
    for name in (OLD, NEW, "lasso", "mean", "naive", "persistence"):
        assert name in report


def test_nothing_of_the_unseen_days_is_shown_when_not_reproduced(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _save_runs(tmp_path, old_error=2.1)
    judged: list[object] = []
    monkeypatch.setattr(models_judgement, "judge", lambda *args: judged.append(args))

    with pytest.raises(ValueError, match=OLD):
        run_judge_models(tmp_path, SHORT)
    assert judged == []


def test_the_command_refuses_to_judge_before_april(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # JEPX publishes a day's prices the day before, so the runs could be there.
    monkeypatch.setattr(models_judgement, "today", lambda: date(2027, 3, 31))

    with pytest.raises(ValueError, match="2027-04-01"):
        main(["judge-models", "--forecasts", str(tmp_path)])


def test_the_command_reads_only_the_runs_through_the_last_reserved_day(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(models_judgement, "today", lambda: date(2027, 4, 1))

    with pytest.raises(FileNotFoundError, match="2027-03-31"):
        main(["judge-models", "--forecasts", str(tmp_path)])


def test_fitted_weights_still_come_from_the_year_before(tmp_path: Path) -> None:
    """The check relies on this: no reserved day may reach the weights."""
    _save_runs(tmp_path, old_error=2.0)
    runs = {
        name: pl.read_parquet(tmp_path / f"{name}_{UNTIL}.parquet") for name in RUNS
    }
    shifted = {
        name: frame.with_columns(
            pl.when(pl.col("day") >= UNSEEN_FROM)
            .then(pl.col("actual") + 1000.0)
            .otherwise(pl.col("actual"))
            .alias("actual")
        )
        for name, frame in runs.items()
    }

    assert compare_forecasts(shifted).fitted.equals(compare_forecasts(runs).fitted)
