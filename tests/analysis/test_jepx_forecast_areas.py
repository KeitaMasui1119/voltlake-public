"""Stage 6: area price forecasts and the P10-P90 band."""

from __future__ import annotations

from datetime import date, datetime, time, timedelta
from pathlib import Path

import numpy as np
import polars as pl
import pytest
from _jepx_synthetic import prices

from analysis.jepx.__main__ import main
from analysis.jepx.forecast import PRICE_FLOOR, price_grid
from analysis.jepx.forecast_areas import (
    MIN_KNOWN_DAYS,
    SERIES,
    SYSTEM,
    adjusted_band,
    band_table,
    read_series,
    score_series,
    simple_band,
    system_plus_gap,
    write_series,
)
from analysis.jepx.forecast_areas_report import (
    RIVALS,
    area_rows,
    areas_that_pass,
    band_verdict,
    closest_rivals,
    run_forecast_areas,
)
from analysis.jepx.forecast_weather import CANDIDATE
from analysis.jepx.weather import POINTS
from analysis.jepx.weather_leads import LEAD_VARIABLES, LEADS

FAST = {"max_iter": 5, "min_samples_leaf": 20}
FIRST, LAST = date(2022, 1, 1), date(2024, 5, 31)


@pytest.fixture(scope="module")
def leads() -> pl.DataFrame:
    start = datetime.combine(FIRST, time())
    hours = [start + timedelta(hours=h) for h in range(((LAST - FIRST).days + 2) * 24)]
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


def _score(frame: pl.DataFrame, leads: pl.DataFrame, series: str) -> pl.DataFrame:
    return score_series(
        frame,
        leads,
        series,
        first_test_year=2023,
        train_start=date(2022, 4, 1),
        params=FAST,
    )


@pytest.fixture(scope="module")
def scored(leads: pl.DataFrame) -> dict[str, pl.DataFrame]:
    frame = prices(FIRST, LAST)
    return {name: _score(frame, leads, name) for name in (SYSTEM, "tokyo")}


def test_an_area_is_scored_on_its_own_price(scored: dict[str, pl.DataFrame]) -> None:
    joined = scored["tokyo"].join(scored[SYSTEM], on=["day", "h", "slot"])
    gap = joined["actual"] - joined["actual_right"]

    # The synthetic Tokyo is one yen dearer in every even time code.
    assert set(gap.round(6).to_list()) == {0.0, 1.0}


def test_the_band_is_around_the_forecast_and_never_crossed(
    scored: dict[str, pl.DataFrame],
) -> None:
    frame = scored[SYSTEM]

    assert (frame["low"] <= frame["high"]).all()
    assert (frame["low"] >= PRICE_FLOOR).all()


def test_the_simple_band_is_the_same_slots_last_28_days() -> None:
    grid = price_grid(
        prices(FIRST, FIRST + timedelta(days=40))
        .filter(pl.col("area_name") == "kansai")
        .select("delivery_date", "time_code", "system_price")
    )

    low, high = simple_band(grid.prices)

    window = grid.prices[3:31, 5]
    assert low[30, 5] == pytest.approx(np.quantile(window, 0.1))
    assert high[30, 5] == pytest.approx(np.quantile(window, 0.9))
    assert np.isnan(low[26]).all()


def test_prices_after_the_origin_change_no_forecast_and_no_band(
    leads: pl.DataFrame, scored: dict[str, pl.DataFrame]
) -> None:
    # Arrange: every price from the last seven days on is another one.
    frame = prices(FIRST, LAST)
    origin = LAST - timedelta(days=7)
    changed = frame.with_columns(
        pl.when(pl.col("delivery_date") > origin)
        .then(pl.col(name) * 3 + 40)
        .otherwise(pl.col(name))
        .alias(name)
        for name in ("area_price", "system_price")
    )

    # Act
    after = _score(changed, leads, "tokyo")
    system = _score(changed, leads, SYSTEM)

    # Assert: what the origin day already forecast stays the same.
    def forecasts(area: pl.DataFrame, whole: pl.DataFrame) -> pl.DataFrame:
        combined = adjusted_band(system_plus_gap(area, whole))
        return combined.filter(
            pl.col("day") - pl.duration(days=pl.col("h")) == origin
        ).drop("actual", "fy")

    before = forecasts(scored["tokyo"], scored[SYSTEM])
    assert before.height == 7 * 48
    assert before.equals(forecasts(after, system))


def _flat(days: int, *, actual: list[float], horizon: int = 1) -> pl.DataFrame:
    """One horizon of a forecast band 9..11 around 10 at a level of 10."""
    first = date(2025, 4, 1)
    return pl.DataFrame(
        {
            "day": [first + timedelta(days=d) for d in range(days) for _ in range(48)],
            "h": horizon,
            "slot": [slot for _ in range(days) for slot in range(1, 49)],
            "actual": [value for value in actual for _ in range(48)],
            "low": 9.0,
            "high": 11.0,
            "level": 10.0,
        }
    )


def test_the_band_widens_by_what_recent_days_missed_it_by() -> None:
    # Every day ends 2 yen above the band, which is 0.2 of the level.
    days = MIN_KNOWN_DAYS + 5
    adjusted = adjusted_band(_flat(days, actual=[13.0] * days))

    last = adjusted.filter(pl.col("day") == pl.col("day").max())
    assert last["adjusted_high"].unique().to_list() == pytest.approx([13.0])
    assert last["adjusted_low"].unique().to_list() == pytest.approx([7.0])


def test_the_band_narrows_when_every_day_stays_well_inside() -> None:
    days = MIN_KNOWN_DAYS + 5
    adjusted = adjusted_band(_flat(days, actual=[10.5] * days))

    last = adjusted.filter(pl.col("day") == pl.col("day").max())
    # The nearer edge is 0.5 yen away on every day.
    assert last["adjusted_high"].unique().to_list() == pytest.approx([10.5])
    assert last["adjusted_low"].unique().to_list() == pytest.approx([9.5])


def test_the_band_is_left_alone_until_enough_days_are_known() -> None:
    # Two days ahead, the target day itself and the one before are not known yet.
    days = MIN_KNOWN_DAYS + 5
    adjusted = adjusted_band(_flat(days, actual=[13.0] * days, horizon=2))

    changed = adjusted.filter(pl.col("adjusted_high") != 11.0)
    first = date(2025, 4, 1) + timedelta(days=MIN_KNOWN_DAYS + 1)
    assert changed["day"].min() == first


def test_coverage_width_and_loss_by_hand() -> None:
    frame = pl.DataFrame(
        {
            "fy": [2025] * 4,
            "actual": [10.0, 12.0, 8.0, 11.0],
            "low": [9.0] * 4,
            "high": [11.0] * 4,
        }
    )

    row = band_table(frame, ["fy"], {"model": ("low", "high")}).row(0, named=True)

    assert row["coverage"] == pytest.approx(0.5)
    assert row["width"] == pytest.approx(2.0)
    # Below 9 costs 0.9 a yen, above 11 the same; inside costs 0.1 of each way.
    low = (0.1 * 1 + 0.1 * 3 + 0.9 * 1 + 0.1 * 2) / 4
    high = (0.1 * 1 + 0.9 * 1 + 0.1 * 3 + 0.1 * 0) / 4
    assert row["loss"] == pytest.approx((low + high) / 2)


def _verdict_table(**values: tuple[float, float]) -> pl.DataFrame:
    """{band: (coverage, loss)}, the same in both years."""
    return pl.DataFrame(
        [
            {"fy": fy, "band": band, "coverage": coverage, "loss": loss}
            for fy in (2025, 2026)
            for band, (coverage, loss) in values.items()
        ]
    )


@pytest.mark.parametrize(
    ("model", "adjusted", "expected"),
    [
        ((0.78, 0.4), (0.80, 0.3), "model"),
        ((0.60, 0.4), (0.80, 0.4), "adjusted"),
        ((0.60, 0.4), (0.95, 0.4), None),
        ((0.78, 0.6), (0.80, 0.6), None),
    ],
)
def test_the_band_is_chosen_by_the_rule_fixed_before_the_results(
    model: tuple[float, float], adjusted: tuple[float, float], expected: str | None
) -> None:
    table = _verdict_table(simple=(0.8, 0.5), model=model, adjusted=adjusted)

    assert band_verdict(table) == expected


def test_one_missing_year_decides_nothing() -> None:
    table = _verdict_table(simple=(0.8, 0.5), model=(0.8, 0.4), adjusted=(0.8, 0.4))

    with pytest.raises(ValueError, match="FY2025 and FY2026"):
        band_verdict(table.filter(pl.col("fy") == 2025))


def test_an_area_passes_only_when_it_wins_in_both_years() -> None:
    errors = pl.DataFrame(
        {
            "series": ["tokyo", "tokyo", "kyushu", "kyushu"],
            "fy": [2025, 2026, 2025, 2026],
            "rival": [2.0, 2.0, 2.0, 2.0],
            "scaled_weather": [1.0, 1.9, 1.0, 2.0],
        }
    )

    assert areas_that_pass(errors, ["rival"]) == ["tokyo"]


def test_a_saved_series_must_end_on_the_day_asked_for(
    tmp_path: Path, scored: dict[str, pl.DataFrame]
) -> None:
    write_series(scored[SYSTEM], tmp_path, SYSTEM, LAST)

    assert read_series(tmp_path, [SYSTEM], LAST)[SYSTEM].equals(scored[SYSTEM])
    with pytest.raises(FileNotFoundError, match="tokyo"):
        read_series(tmp_path, [SYSTEM, "tokyo"], LAST)
    with pytest.raises(ValueError, match="ends on"):
        write_series(scored[SYSTEM], tmp_path, SYSTEM, LAST + timedelta(days=1))


def test_the_lead_is_over_the_rival_with_the_smallest_error() -> None:
    # Arrange: four weeks at 10 yen; the best rival misses by 2, the forecast by 0.5.
    days = [date(2025, 4, 1) + timedelta(days=n) for n in range(28)]
    misses = dict.fromkeys(RIVALS, 5.0) | {"avg7d": -2.0, CANDIDATE: 0.5}
    ahead = pl.DataFrame({"day": days, "fy": 2025, "series": "tokyo"}).with_columns(
        pl.lit(10.0).alias("actual"),
        *(pl.lit(10.0 + miss).alias(name) for name, miss in misses.items()),
    )

    # Act
    row = closest_rivals(ahead).row(0, named=True)

    # Assert
    assert row["rival"] == "avg7d"
    assert (row["lead"], row["low"], row["high"]) == pytest.approx((1.5, 1.5, 1.5))


def test_a_spike_is_the_dearest_5_percent_of_the_areas_own_prices(
    scored: dict[str, pl.DataFrame],
) -> None:
    # Arrange: Kyushu ten yen cheaper, so that no price of it is among the others'.
    cheap = scored[SYSTEM].with_columns(pl.col("actual") - 10)
    frames = {name: cheap if name == "kyushu" else scored[SYSTEM] for name in SERIES}

    # Act
    rows = area_rows(frames).filter(pl.col("h") == 1)

    # Assert
    shares = rows.group_by("series", "fy").agg(pl.col("spike").mean())
    assert shares.height == 9 * scored[SYSTEM]["fy"].n_unique()
    by_area = shares.group_by("series").agg(pl.col("spike").mean())
    assert by_area["spike"].n_unique() == 1
    assert 0.04 < by_area["spike"][0] < 0.08


def test_the_command_scores_nothing_after_until(
    tmp_path: Path, leads: pl.DataFrame, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Arrange
    until = LAST - timedelta(days=10)
    prices(FIRST, LAST).write_parquet(tmp_path / "prices.parquet")
    leads.write_parquet(tmp_path / "leads.parquet")
    seen: list[date] = []

    def score(frame: pl.DataFrame, _leads: pl.DataFrame, _series: str) -> pl.DataFrame:
        days = frame["delivery_date"]
        seen.append(days.max())  # pyright: ignore[reportArgumentType]
        return pl.DataFrame({"day": days.unique()})

    monkeypatch.setattr("analysis.jepx.__main__.score_series", score)
    files = ["--data", str(tmp_path / "prices.parquet")]
    files += ["--leads", str(tmp_path / "leads.parquet")]
    files += ["--forecasts", str(tmp_path / "scores")]

    # Act
    main(["backtest-areas", *files, "--series", "tokyo", "--until", str(until)])

    # Assert: cut, and saved under that day only.
    assert seen == [until]
    assert read_series(tmp_path / "scores", ["tokyo"], until)
    with pytest.raises(FileNotFoundError):
        read_series(tmp_path / "scores", ["tokyo"], LAST)


def test_the_days_kept_for_the_final_judgement_are_refused() -> None:
    with pytest.raises(ValueError, match="score-reserved-days"):
        main(["backtest-areas", "--until", "2026-12-06"])


def test_the_command_names_the_series_still_to_be_scored(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError, match="kyushu; run backtest-areas"):
        main(["forecast-areas", "--until", "2026-12-05", "--forecasts", str(tmp_path)])


def test_the_report_has_every_series_and_three_charts(
    tmp_path: Path, scored: dict[str, pl.DataFrame]
) -> None:
    # Arrange: the test years stand in for FY2025 and FY2026.
    frames = {
        name: scored["tokyo" if name != SYSTEM else SYSTEM].with_columns(
            pl.col("fy") + 2
        )
        for name in SERIES
    }

    # Act
    text = run_forecast_areas(frames, tmp_path)

    # Assert
    assert "areas that pass" in text
    assert "band adopted" in text
    assert len(list(tmp_path.glob("*.png"))) == 3
