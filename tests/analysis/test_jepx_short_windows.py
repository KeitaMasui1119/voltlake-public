"""Stage 10: LASSO relearned every day on short windows, and what it adds."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import date, timedelta
from pathlib import Path

import numpy as np
import polars as pl
import pytest
from _jepx_synthetic import prices

from analysis.jepx import models, plots, short_windows, short_windows_report
from analysis.jepx.__main__ import main
from analysis.jepx.forecast import PriceGrid, price_grid
from analysis.jepx.load import system_prices
from analysis.jepx.model_days import Rows, build_rows
from analysis.jepx.models import MEMBERS, Lasso
from analysis.jepx.models_backtest import (
    BASELINE,
    PROPHET,
    RUNS,
    read_runs,
    write_run,
)
from analysis.jepx.short_windows import PENALTIES as PENALTIES_USED
from analysis.jepx.short_windows import (
    SAVED,
    WINDOWS,
    best_penalties,
    daily_forecasts,
    day_ahead,
    known_days,
    run_window,
    yearly_forecasts,
)
from analysis.jepx.short_windows_report import (
    FIVE,
    JUDGED_PERIOD,
    SEEN_ERRORS,
    SHORT,
    Comparison,
    compare_windows,
    day_ahead_of,
    judge,
    run_compare_windows,
)
from analysis.jepx.weather_leads import LEAD_VARIABLES, LEADS

PENALTIES = (0.01, 0.001)
ASKED = date(2022, 6, 20)
# Three made-up years of 63 days; the last two are judged.
YEAR_DAYS = 63
UNTIL = date(2025, 7, 31)
PERIOD = (UNTIL - timedelta(days=2 * YEAR_DAYS - 1), UNTIL)


@pytest.fixture(autouse=True)
def one_thread(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(models, "THREADS", 1)


def _grid(changed_from: date | None = None) -> PriceGrid:
    table = system_prices(prices(date(2022, 1, 1), date(2022, 6, 30)))
    if changed_from:
        table = table.with_columns(
            pl.when(pl.col("delivery_date") >= changed_from)
            .then(pl.col("system_price") * 3 + 7)
            .otherwise(pl.col("system_price"))
            .alias("system_price")
        )
    return price_grid(table)


def _rows(grid: PriceGrid) -> Rows:
    rng = np.random.default_rng(0)
    shape = (len(grid.days), 48, len(LEAD_VARIABLES))
    weather = {lead: rng.normal(size=shape) for lead in LEADS}
    return day_ahead(build_rows(grid, weather, grid.days.index(date(2022, 2, 10))))


def test_the_windows_are_the_designs() -> None:
    assert dict(WINDOWS) == {
        "lasso_56": 56,
        "lasso_84": 84,
        "lasso_3y": 3 * 365,
        "lasso_all": None,
    }


def test_the_penalties_are_stage_eights_and_a_stronger_one() -> None:
    assert PENALTIES_USED[0] == 0.058
    assert sorted(PENALTIES_USED[1:]) == sorted(Lasso().penalties)
    assert list(PENALTIES_USED) == sorted(PENALTIES_USED, reverse=True)


def test_only_the_day_ahead_is_kept() -> None:
    rows = _rows(_grid())

    assert set(rows.horizon) == {1}
    assert len(np.unique(rows.target)) == len(rows.target)


@pytest.mark.parametrize("window", [56, 84])
def test_a_forecast_learns_from_the_last_days_before_it(window: int) -> None:
    grid = _grid()
    day = grid.days.index(ASKED)

    learned = known_days(_rows(grid), day, window)

    assert sorted(learned.target) == list(range(day - window, day))


def test_without_a_window_every_earlier_day_is_learned_from() -> None:
    grid = _grid()
    rows, day = _rows(grid), grid.days.index(ASKED)

    learned = known_days(rows, day, None)

    assert sorted(learned.target) == list(range(rows.target.min(), day))


def test_each_day_is_forecast_as_stage_eights_lasso_would() -> None:
    grid = _grid()
    rows, day = _rows(grid), grid.days.index(ASKED)
    targets = np.array([day, day + 1])

    found = daily_forecasts(rows, 56, targets, PENALTIES)

    assert found.shape == (2, 2, 48)
    for position, target in enumerate(targets):
        for index, penalty in enumerate(PENALTIES):
            predict = Lasso(PENALTIES, (56,)).fit(
                rows.where(rows.target < target), {"window": 56, "penalty": penalty}
            )
            np.testing.assert_allclose(
                found[index, position], predict(rows.where(rows.target == target))[0]
            )


def test_a_price_of_the_day_or_later_changes_no_forecast() -> None:
    grid = _grid()
    target = np.array([grid.days.index(ASKED)])

    usual = daily_forecasts(_rows(grid), 56, target, PENALTIES)
    changed = daily_forecasts(_rows(_grid(ASKED)), 56, target, PENALTIES)
    earlier = daily_forecasts(
        _rows(_grid(ASKED - timedelta(days=1))), 56, target, PENALTIES
    )

    np.testing.assert_array_equal(usual, changed)
    assert not np.allclose(usual, earlier)


def test_learned_once_every_day_uses_the_prices_before_the_first() -> None:
    first = _grid().days.index(ASKED)
    days = np.arange(first, first + 3)

    once = yearly_forecasts(_rows(_grid()), 84, days, PENALTIES)
    changed = yearly_forecasts(_rows(_grid(ASKED)), 84, days[:1], PENALTIES)
    daily = daily_forecasts(_rows(_grid()), 84, days, PENALTIES)

    assert once.shape == (len(PENALTIES), 3, 48)
    np.testing.assert_allclose(once[:, 0], daily[:, 0], atol=1e-9)
    np.testing.assert_allclose(once[:, 0], changed[:, 0], atol=1e-9)
    assert not np.allclose(once[:, 2], daily[:, 2])


def test_the_run_learned_once_learns_at_the_start_of_every_year(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    firsts: list[int] = []

    def fake(
        rows: Rows, window: int, targets: np.ndarray, penalties: Sequence[float]
    ) -> np.ndarray:
        assert window == models.THREE_YEARS
        firsts.append(int(targets[0]))
        return np.zeros((len(penalties), len(targets), 48))

    monkeypatch.setattr(short_windows, "yearly_forecasts", fake)
    frame, details = _run(monkeypatch, later=0.0, name="lasso_3y_once")

    days = [date(2022, 1, 1) + timedelta(days=first) for first in firsts]
    assert days == [date(year, 4, 1) for year in (2023, 2024, 2025)]
    assert frame["fy"].unique().sort().to_list() == [2024, 2025]
    assert set(details) == {"2024", "2025"}


def test_a_years_penalty_is_the_best_of_the_year_before() -> None:
    years = np.repeat([2023, 2024, 2025], 2)
    actual = np.zeros((6, 48))
    # Errors per penalty and day: the first wins 2023, the second 2024.
    errors = np.array([[1, 1, 5, 5, 0, 0], [2, 2, 3, 3, 9, 9]], dtype=float)
    cube = np.repeat(errors[:, :, None], 48, axis=2)

    practice = best_penalties(cube, actual, years)

    assert practice == {2024: 0, 2025: 1}


def _fake_daily(later: float) -> object:
    """Forecasts that miss by 1 or 2, and by ``later`` in the last year."""

    def daily(
        rows: Rows, window: int | None, targets: np.ndarray, penalties: object
    ) -> np.ndarray:
        actual = rows.actual[np.searchsorted(rows.target, targets)]
        size = np.where(targets >= targets[-90], later, 1.0)[:, None]
        return np.stack([actual + size, actual + 2.0])

    return daily


def _run(
    monkeypatch: pytest.MonkeyPatch, later: float, name: str = "lasso_56"
) -> tuple[pl.DataFrame, Mapping]:
    monkeypatch.setattr(short_windows, "daily_forecasts", _fake_daily(later))
    first, last = date(2022, 1, 1), date(2025, 7, 31)
    monkeypatch.setattr(
        short_windows,
        "lead_grids",
        lambda _, grid_days: {
            lead: np.zeros((len(grid_days), 48, len(LEAD_VARIABLES))) for lead in LEADS
        },
    )
    return run_window(
        name,
        prices(first, last),
        pl.DataFrame(),
        first_year=2025,
        train_start=date(2022, 4, 1),
        penalties=PENALTIES,
    )


def test_a_run_holds_the_year_before_the_judged_ones(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    frame, details = _run(monkeypatch, later=1.0)

    assert frame["fy"].unique().sort().to_list() == [2024, 2025]
    assert (frame["day"].min(), frame["day"].max()) == (date(2024, 4, 1), UNTIL)
    assert frame["h"].unique().to_list() == [1]
    assert frame.columns == ["fy", "day", "h", "slot", "actual", "forecast"]
    assert {year: chosen["setting"] for year, chosen in details.items()} == {
        "2024": {"window": 56, "penalty": 0.01},
        "2025": {"window": 56, "penalty": 0.01},
    }


def test_the_judged_years_errors_do_not_choose_its_penalty(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The first penalty is the worse one in FY2025, and is still used there."""
    _, details = _run(monkeypatch, later=50.0)

    assert details["2025"]["setting"]["penalty"] == 0.01


def _save(folder: Path, sizes: Mapping[str, float]) -> None:
    """Runs whose forecasts miss by the given sizes, each in its own hours."""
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
    for name in (*RUNS, *SAVED):
        size = sizes.get(name, 4.0)
        if name == BASELINE:
            columns = ("naive", "avg4w", "avg7d", "persistence", "current")
            frame = judged.with_columns(
                *((pl.col("actual") + 3.0).alias(other) for other in columns),
                (pl.col("actual") + 2.0).alias("scaled_weather"),
            )
        else:
            kept = judged if name == PROPHET else rows
            kept = kept.filter(pl.col("h") == 1) if name in SAVED else kept
            frame = kept.with_columns((pl.col("actual") + size).alias("forecast"))
        write_run(frame, {}, folder, name, UNTIL)


def _compare(folder: Path) -> Comparison:
    runs, _ = read_runs(folder, UNTIL)
    return compare_windows(folder, UNTIL, runs, day_ahead_of(runs))


BEST = next(iter(MEMBERS))
SEEN = {2024: 1.0, 2025: 1.0}


def test_the_errors_to_find_again_are_the_designs() -> None:
    assert dict(SEEN_ERRORS) == {2025: 1.227, 2026: 2.670}
    assert (date(2025, 4, 1), date(2026, 12, 5)) == JUDGED_PERIOD


def test_a_closer_short_window_lowers_the_error_in_both_years(tmp_path: Path) -> None:
    _save(tmp_path, {BEST: 1.0, "lasso_56": 0.4})

    compared = _compare(tmp_path)
    verdict = judge(compared.frame)

    assert verdict.better and verdict.clear
    assert verdict.gains[2024] == pytest.approx((0.6, 0.6, 0.6))
    weights = compared.weights.filter(pl.col("mix") == SHORT)
    assert weights["fy"].unique().sort().to_list() == [2024, 2025]
    assert set(weights["model"]) == {*MEMBERS, "lasso_56", "lasso_84"}


def test_weights_come_from_the_year_before(tmp_path: Path) -> None:
    """A model that turns good only in the last year gets no weight there."""
    _save(tmp_path, {BEST: 1.0})
    path = tmp_path / f"lasso_56_{UNTIL}.parquet"
    late = pl.read_parquet(path).with_columns(
        pl.when(pl.col("fy") == 2025)
        .then(pl.col("actual"))
        .otherwise(pl.col("forecast"))
        .alias("forecast")
    )
    late.write_parquet(path)

    weights = _compare(tmp_path).weights

    used = weights.filter(
        pl.col("mix") == SHORT, pl.col("fy") == 2025, pl.col("model") == "lasso_56"
    )
    assert used["weight"].item() == pytest.approx(0.0, abs=1e-9)


def _frame(short_by_year: Mapping[int, np.ndarray | float]) -> pl.DataFrame:
    parts = []
    for year, sizes in short_by_year.items():
        per_day = np.broadcast_to(np.asarray(sizes, dtype=float), 70)
        days = [date(year, 4, 1) + timedelta(days=n) for n in range(70)]
        parts.append(
            pl.DataFrame(
                {
                    "fy": [year] * 70,
                    "day": days,
                    "actual": [10.0] * 70,
                    FIVE: [12.0] * 70,
                    SHORT: 10.0 + per_day,
                }
            )
        )
    return pl.concat(parts)


@pytest.mark.parametrize(
    ("first", "second", "better"),
    [(1.9, 1.9, True), (1.5, 2.1, False), (2.1, 1.5, False), (1.5, 2.0, False)],
    ids=["both", "only the first", "only the second", "a tie"],
)
def test_both_years_have_to_be_better(
    first: float, second: float, better: bool
) -> None:
    assert judge(_frame({2025: first, 2026: second})).better is better


def test_a_win_within_chance_is_better_but_not_clear() -> None:
    weeks = np.arange(70) // 7 % 2
    verdict = judge(_frame({2025: 1.0, 2026: np.where(weeks == 0, 0.5, 3.3)}))

    assert verdict.better
    assert not verdict.clear


@pytest.fixture
def out(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setattr(plots, "FONT_FILES", ())
    return tmp_path / "img"


def test_the_report_has_the_verdict_the_tables_and_the_chart(
    tmp_path: Path, out: Path
) -> None:
    _save(tmp_path, {BEST: 1.0, "lasso_56": 0.4})

    report = run_compare_windows(tmp_path, UNTIL, out, seen=SEEN, period=PERIOD)

    assert "yes, clearly better" in report
    for name in (*SAVED, SHORT, FIVE, "window_mean", "fitted_daily"):
        assert name in report
    assert "fitted_short FY2025" in report
    assert [path.name for path in out.iterdir()] == ["23_short_windows.png"]


def test_nothing_new_is_mixed_when_the_known_error_is_not_found(
    tmp_path: Path, out: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _save(tmp_path, {BEST: 1.1, "lasso_56": 0.4})

    mixed: list[object] = []
    monkeypatch.setattr(
        short_windows_report, "compare_windows", lambda *args: mixed.append(args)
    )

    with pytest.raises(ValueError, match=r"fitted scores 1\.1000 in 2024, not 1\.0"):
        run_compare_windows(tmp_path, UNTIL, out, seen=SEEN, period=PERIOD)
    assert mixed == []
    assert not out.exists()


def test_a_missing_half_hour_stops_the_report(tmp_path: Path, out: Path) -> None:
    _save(tmp_path, {BEST: 1.0})
    longer = (PERIOD[0] - timedelta(days=1), PERIOD[1])

    with pytest.raises(ValueError, match="every half-hour"):
        run_compare_windows(tmp_path, UNTIL, out, seen=SEEN, period=longer)


def test_windows_that_cover_other_days_are_refused(tmp_path: Path) -> None:
    _save(tmp_path, {BEST: 1.0})
    path = tmp_path / f"lasso_84_{UNTIL}.parquet"
    pl.read_parquet(path).filter(pl.col("slot") != 7).write_parquet(path)

    with pytest.raises(ValueError, match="lasso_84 covers other"):
        _compare(tmp_path)


def test_a_window_not_run_says_how_to_run_it(tmp_path: Path) -> None:
    _save(tmp_path, {BEST: 1.0})
    (tmp_path / f"lasso_84_{UNTIL}.parquet").unlink()

    with pytest.raises(FileNotFoundError, match=r"lasso_84.*backtest-windows"):
        _compare(tmp_path)


@pytest.mark.parametrize("command", ["backtest-windows", "compare-windows"])
def test_the_commands_refuse_the_days_kept_unseen(command: str) -> None:
    with pytest.raises(ValueError, match="2026-12-06"):
        main([command, "--until", "2026-12-06"])
    with pytest.raises(SystemExit):
        main([command, "--until", "2026-12-06", "--score-reserved-days"])


def test_the_command_saves_only_the_asked_windows(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    asked: list[str] = []

    def fake(name: str, *_: object) -> tuple[pl.DataFrame, dict]:
        asked.append(name)
        return pl.DataFrame({"day": [UNTIL], "forecast": [1.0]}), {}

    monkeypatch.setattr("analysis.jepx.__main__.run_window", fake)
    monkeypatch.setattr("analysis.jepx.__main__.read_prices", lambda *_: None)
    monkeypatch.setattr("analysis.jepx.__main__.read_weather", lambda *_: None)

    main(
        [
            "backtest-windows",
            *("--windows", "lasso_84"),
            *("--until", str(UNTIL)),
            *("--forecasts", str(tmp_path)),
        ]
    )

    assert asked == ["lasso_84"]
    assert f"lasso_84_{UNTIL}.parquet" in capsys.readouterr().out


def test_the_slot_inputs_are_not_carried_along() -> None:
    """They are the bulk of the rows, and LASSO does not read them."""
    assert _rows(_grid()).slots.size == 0
