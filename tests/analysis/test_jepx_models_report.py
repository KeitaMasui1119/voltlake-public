"""Stage 8: saving the forecasts, the verdict fixed beforehand, and the tables."""

from __future__ import annotations

from datetime import date, datetime, time, timedelta
from pathlib import Path

import numpy as np
import polars as pl
import pytest
from _jepx_synthetic import prices

from analysis.jepx import models_backtest, plots
from analysis.jepx.__main__ import main
from analysis.jepx.forecast import MODEL_PARAMS
from analysis.jepx.models import MEMBERS, SimilarDays
from analysis.jepx.models_backtest import (
    BASELINE,
    PROPHET,
    RUNS,
    read_runs,
    run_model,
    write_run,
)
from analysis.jepx.models_report import (
    COMBINATIONS,
    JUDGED_PERIOD,
    MEAN,
    check_baseline,
    compare_forecasts,
    is_adopted,
    run_compare_models,
)
from analysis.jepx.weather import POINTS
from analysis.jepx.weather_leads import LEAD_VARIABLES, LEADS

FIRST, UNTIL = date(2022, 1, 1), date(2025, 7, 31)
FIRST_YEAR = 2024
YEAR_DAYS = 63
# The last two of the three made-up years.
PERIOD = (UNTIL - timedelta(days=2 * YEAR_DAYS - 1), UNTIL)
KEYS = ["fy", "day", "h", "slot"]


def _rows() -> pl.DataFrame:
    """Three short made-up years of 63 days, the last ending on ``UNTIL``."""
    first = UNTIL - timedelta(days=3 * YEAR_DAYS - 1)
    days = [first + timedelta(days=i) for i in range(3 * YEAR_DAYS)]
    index = np.arange(len(days) * 7 * 48)
    slot = index % 48 + 1
    return pl.DataFrame(
        {
            "fy": (FIRST_YEAR - 1 + index // (YEAR_DAYS * 7 * 48)).astype(np.int32),
            "day": [days[i] for i in index // (7 * 48)],
            "h": index // 48 % 7 + 1,
            "slot": slot,
            "actual": 10 + 3 * np.sin(slot / 48 * 2 * np.pi),
        }
    )


def _made_up_runs(errors: dict[str, float]) -> dict[str, pl.DataFrame]:
    """Forecasts with errors of a chosen size, alternating in sign by model."""
    rng = np.random.default_rng(0)
    before = _rows()
    judged = before.filter(pl.col("fy") >= FIRST_YEAR)
    runs = {}
    for name in RUNS:
        rows = judged if name in (BASELINE, PROPHET) else before
        noise = rng.normal(0, errors.get(name, 1.0), rows.height)
        forecast = rows["actual"] + pl.Series(noise)
        if name == BASELINE:
            simple = ("naive", "avg4w", "avg7d", "persistence", "current")
            runs[name] = rows.with_columns(
                *((pl.col("actual") + 2.0).alias(column) for column in simple),
                scaled_weather=forecast,
            )
        else:
            runs[name] = rows.with_columns(forecast=forecast)
    return runs


def test_the_average_of_independent_errors_wins_and_is_adopted() -> None:
    compared = compare_forecasts(_made_up_runs({BASELINE: 1.0}))

    assert is_adopted(compared.frame, PERIOD) is True
    errors = compared.frame.select(
        *((pl.col(name) - pl.col("actual")).abs().mean() for name in (MEAN, "lasso"))
    ).row(0)
    # Five independent errors of the same size average to 1/sqrt(5) of it.
    assert errors[0] / errors[1] == pytest.approx(1 / np.sqrt(5), rel=0.05)


def test_the_average_is_not_adopted_when_it_loses_one_year() -> None:
    runs = _made_up_runs({BASELINE: 1.0})
    actual = pl.col("actual")
    runs[BASELINE] = runs[BASELINE].with_columns(
        scaled_weather=pl.when(pl.col("fy") == 2025)
        .then(actual)
        .otherwise(pl.col("scaled_weather"))
    )

    assert is_adopted(compare_forecasts(runs).frame, PERIOD) is False


def test_only_the_day_ahead_decides() -> None:
    runs = _made_up_runs({BASELINE: 1.0})
    runs[BASELINE] = runs[BASELINE].with_columns(
        scaled_weather=pl.when(pl.col("h") > 1)
        .then(pl.col("actual"))
        .otherwise(pl.col("scaled_weather"))
    )

    assert is_adopted(compare_forecasts(runs).frame, PERIOD) is True


@pytest.mark.parametrize(
    "missing",
    [
        pl.col("fy") == 2025,
        pl.col("day") == PERIOD[1],
        pl.col("day") == PERIOD[0],
        pl.col("day") == PERIOD[0] + timedelta(days=80),
        (pl.col("day") == PERIOD[0] + timedelta(days=80)) & (pl.col("slot") == 7),
    ],
    ids=["a year", "the last day", "the first day", "a day between", "a half-hour"],
)
def test_anything_but_the_whole_period_leaves_the_verdict_open(
    missing: pl.Expr,
) -> None:
    frame = compare_forecasts(_made_up_runs({BASELINE: 1.0})).frame

    assert is_adopted(frame.filter(~missing), PERIOD) is None


def test_the_period_to_judge_is_the_designs() -> None:
    assert (date(2025, 4, 1), date(2026, 12, 5)) == JUDGED_PERIOD


def test_fitted_weights_come_from_the_year_before() -> None:
    runs = _made_up_runs({"lasso": 0.01})
    # In the last year the best model changes, which its own weights must not know.
    runs["lasso"] = runs["lasso"].with_columns(
        forecast=pl.when(pl.col("fy") == 2025)
        .then(pl.col("actual") + 9.0)
        .otherwise(pl.col("forecast"))
    )

    weights = compare_forecasts(runs).fitted

    last = weights.filter((pl.col("fy") == 2025) & (pl.col("model") == "lasso"))
    assert last["weight"].min() == pytest.approx(1.0, abs=0.02)


def test_runs_with_different_days_are_refused() -> None:
    runs = _made_up_runs({})
    runs["lasso"] = runs["lasso"].filter(pl.col("day") > pl.col("day").min())

    with pytest.raises(ValueError, match="lasso"):
        compare_forecasts(runs)


def test_a_baseline_unlike_stage_4b_stops_the_verdict() -> None:
    frame = pl.DataFrame(
        {
            "fy": [2025, 2026],
            "h": [1, 1],
            "actual": [0.0, 0.0],
            "scaled_weather": [1.308, 3.1],
        }
    )

    with pytest.raises(ValueError, match="2026"):
        check_baseline(frame)
    check_baseline(frame.with_columns(scaled_weather=pl.Series([1.3081, 2.9259])))


def test_the_report_writes_its_tables_and_charts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Reading Meiryo from the Windows disk would take most of the test's time.
    monkeypatch.setattr(plots, "FONT_FILES", (tmp_path / "none.ttc",))
    for name, frame in _made_up_runs({BASELINE: 1.0}).items():
        details = {
            str(year): {
                "setting": {"size": 3},
                "practice": [[{"size": 3}, 1.25]],
                "importance": {"price": 0.5, "calendar": 0.2, "weather": 0.1},
            }
            for year in (2023, 2024, 2025)
        }
        write_run(frame, details if name in MEMBERS else {}, tmp_path, name, UNTIL)

    report = run_compare_models(tmp_path, UNTIL, tmp_path / "img", PERIOD)

    assert "adopted: yes" in report
    for heading in ("day ahead", "confidence set", "importance", "settings"):
        assert heading in report
    assert len(list((tmp_path / "img").glob("*.png"))) == 4


def test_reading_names_the_runs_that_are_missing(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError, match=r"lasso.*backtest-models"):
        read_runs(tmp_path, UNTIL)


@pytest.fixture(scope="module")
def leads() -> pl.DataFrame:
    start = datetime.combine(FIRST, time())
    hours = [start + timedelta(hours=h) for h in range(((UNTIL - FIRST).days + 2) * 24)]
    rng = np.random.default_rng(0)
    return pl.concat(
        pl.DataFrame(
            {
                "area_name": area,
                "lead": lead,
                "time": hours,
                **{name: rng.normal(size=len(hours)) for name in LEAD_VARIABLES},
            }
        )
        for area in POINTS
        for lead in LEADS
    )


def test_a_member_is_forecast_from_the_year_before_the_first_judged(
    leads: pl.DataFrame, monkeypatch: pytest.MonkeyPatch
) -> None:
    small = {**MEMBERS, "similar_days": SimilarDays((10,), (1.0,))}
    monkeypatch.setattr(models_backtest, "MEMBERS", small)

    frame, details = run_model(
        "similar_days",
        prices(FIRST, UNTIL),
        leads,
        first_year=FIRST_YEAR + 1,
        train_start=date(2022, 4, 1),
    )

    assert frame["fy"].unique().sort().to_list() == [2024, 2025]
    assert frame["day"].min() == date(2024, 4, 1)
    assert frame["day"].max() == UNTIL
    assert frame.select(KEYS).is_unique().all()
    assert details["2025"]["setting"] == {"neighbours": 10, "weather_weight": 1.0}
    # Measured on the judged years only.
    assert "importance" not in details["2024"]
    assert set(details["2025"]["importance"]) == {"price", "calendar", "weather"}


def test_the_baseline_run_is_the_stage_4b_comparison(
    leads: pl.DataFrame, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setitem(MODEL_PARAMS, "max_iter", 3)  # type: ignore[index]

    frame, _ = run_model(
        BASELINE,
        prices(FIRST, UNTIL),
        leads,
        first_year=2025,
        train_start=date(2022, 4, 1),
    )

    assert {"actual", "naive", "current", "scaled_weather"} <= set(frame.columns)
    assert frame["fy"].unique().to_list() == [2025]


@pytest.mark.parametrize("command", ["backtest-models"])
def test_the_reserved_days_are_refused(command: str, tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="kept for judging"):
        main([command, "--until", "2026-12-06", "--forecasts", str(tmp_path)])


def test_every_combination_is_in_the_comparison() -> None:
    frame = compare_forecasts(_made_up_runs({})).frame

    assert set(COMBINATIONS) <= set(frame.columns)
    assert MEAN in COMBINATIONS
