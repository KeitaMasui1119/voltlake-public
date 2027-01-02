"""The forecast of one origin day: the evaluation's model, and nothing later."""

from __future__ import annotations

from datetime import date, datetime, timedelta

import numpy as np
import polars as pl
import pytest
from _jepx_synthetic import prices

from analysis.jepx import forecast_daily
from analysis.jepx.forecast import price_grid
from analysis.jepx.forecast_daily import MissingWeatherError, forecast_from
from analysis.jepx.forecast_weather import CANDIDATE, compare
from analysis.jepx.load import system_prices
from analysis.jepx.weather import POINTS
from analysis.jepx.weather_leads import LEAD_VARIABLES, LEADS, lead_grids

FAST = {"max_iter": 5, "min_samples_leaf": 20}
FIRST, LAST = date(2022, 1, 1), date(2024, 4, 20)
TRAIN_START = date(2022, 4, 1)
# The first day the evaluation forecasts in fiscal 2024 is the day after this.
ORIGIN = date(2024, 3, 31)
MIDNIGHT = datetime.combine(ORIGIN, datetime.min.time())


@pytest.fixture(scope="module")
def system() -> pl.DataFrame:
    return system_prices(prices(FIRST, LAST))


@pytest.fixture(scope="module")
def leads() -> pl.DataFrame:
    """Every lead of every hour, each a different number."""
    hours = ((LAST - FIRST).days + 2) * 24
    start = datetime.combine(FIRST, datetime.min.time())
    times = [start + timedelta(hours=i) for i in range(hours)]
    rng = np.random.default_rng(1)
    return pl.concat(
        pl.DataFrame({"time": times}).select(
            pl.lit(area).alias("area_name"),
            pl.lit(lead).alias("lead"),
            "time",
            *(pl.Series(name, rng.normal(size=hours)) for name in LEAD_VARIABLES),
        )
        for area in POINTS
        for lead in LEADS
    )


def _issued(leads: pl.DataFrame) -> pl.DataFrame:
    """One forecast for the days ahead that says what the history says later.

    A midnight ends one day and starts the next, so two leads hold it. The later
    one is taken, but for the last midnight, which only ends a day.
    """
    last = MIDNIGHT + timedelta(days=max(LEADS))
    day = (pl.col("time") - MIDNIGHT).dt.total_days()
    lead = (day + 1).clip(upper_bound=max(LEADS))
    return leads.filter(pl.col("time") <= last, pl.col("lead") == lead, day >= 1).drop(
        "lead"
    )


def _through(system: pl.DataFrame, origin: date) -> pl.DataFrame:
    return system.filter(pl.col("delivery_date") <= origin)


def _forecast(
    system: pl.DataFrame, leads: pl.DataFrame, issued: pl.DataFrame
) -> pl.DataFrame:
    return forecast_from(
        _through(system, ORIGIN), leads, issued, train_start=TRAIN_START, params=FAST
    )


def _midnights_agree(leads: pl.DataFrame) -> pl.DataFrame:
    """Give a midnight the same value in every lead, as one forecast would."""
    first = pl.col("lead") == min(LEADS)
    midnights = leads.filter(first & (pl.col("time").dt.hour() == 0)).drop("lead")
    return leads.join(
        midnights, on=["area_name", "time"], how="left", suffix="_same"
    ).select(
        "area_name",
        "lead",
        "time",
        *(pl.coalesce(f"{name}_same", name).alias(name) for name in LEAD_VARIABLES),
    )


def test_it_is_the_forecast_the_evaluation_makes(
    system: pl.DataFrame, leads: pl.DataFrame
) -> None:
    same = _midnights_agree(leads)

    daily = _forecast(system, same, _issued(same))

    grid = price_grid(system)
    scored = compare(
        grid,
        lead_grids(same, grid.days),
        first_test_year=2024,
        train_start=TRAIN_START,
        params=FAST,
    ).filter(pl.col("day") == ORIGIN + pl.duration(days="h"))
    both = daily.join(
        scored,
        left_on=["target_date", "horizon_days", "time_code"],
        right_on=["day", "h", "slot"],
        validate="1:1",
    )
    assert both.height == daily.height == 7 * 48
    np.testing.assert_allclose(both["forecast_price"], both[CANDIDATE])
    for name in ("naive", "avg4w", "persistence"):
        np.testing.assert_allclose(both[f"{name}_price"], both[name])


def test_the_last_day_with_a_price_is_the_origin(
    system: pl.DataFrame, leads: pl.DataFrame
) -> None:
    """So no price of a day it forecasts can be among its inputs."""
    daily = _forecast(system, leads, _issued(leads))

    assert daily["origin_date"].unique().to_list() == [ORIGIN]
    ahead = [ORIGIN + timedelta(days=h) for h in range(1, 8)]
    assert sorted(daily["target_date"].unique()) == ahead


def test_the_history_after_the_origin_changes_nothing(
    system: pl.DataFrame, leads: pl.DataFrame
) -> None:
    late = pl.col("time") > MIDNIGHT + timedelta(days=1)
    changed = leads.with_columns(
        pl.when(late).then(999.0).otherwise(pl.col(name)).alias(name)
        for name in LEAD_VARIABLES
    )

    before = _forecast(system, leads, _issued(leads))
    after = _forecast(system, changed, _issued(leads))

    assert after.equals(before)


def test_the_forecast_for_the_days_ahead_is_used(
    system: pl.DataFrame, leads: pl.DataFrame
) -> None:
    """With prices that follow the temperature, a warmer forecast moves them."""
    known = leads.filter(pl.col("lead") == min(LEADS)).drop("lead")
    agreed = pl.concat(known.with_columns(pl.lit(lead).alias("lead")) for lead in LEADS)
    hour = pl.col("delivery_date").cast(pl.Datetime) + pl.duration(
        hours=(pl.col("time_code") - 1) // 2
    )
    warmth = known.group_by("time").agg(pl.col("temperature_2m").mean())
    driven = (
        system.with_columns(hour.alias("time"))
        .join(warmth, on="time", how="left", maintain_order="left")
        .with_columns(pl.col("system_price") + 20 * pl.col("temperature_2m"))
        .select(system.columns)
    )
    issued = _issued(agreed)
    warmer = issued.with_columns(pl.col("temperature_2m") + 5)

    before = _forecast(driven, agreed, issued)
    after = _forecast(driven, agreed, warmer)

    change = after.with_columns(
        (pl.col("forecast_price") - before["forecast_price"]).alias("change")
    )
    by_day = change.group_by("horizon_days").agg(pl.col("change").mean())
    moved = by_day.filter(pl.col("change") > 1)["horizon_days"]
    assert sorted(moved) == [1, 2, 3, 4, 5, 6]
    # Seven days ahead reads no weather.
    assert change.filter(pl.col("horizon_days") == 7)["change"].abs().max() == 0


def test_a_forecast_without_all_its_weather_is_refused(
    system: pl.DataFrame, leads: pl.DataFrame
) -> None:
    short = _issued(leads).filter(pl.col("time") < MIDNIGHT + timedelta(days=6))

    with pytest.raises(MissingWeatherError, match="days after 2024-03-31"):
        _forecast(system, leads, short)


def test_an_unfinished_history_is_refused(
    system: pl.DataFrame, leads: pl.DataFrame, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(forecast_daily, "FIRST_DAY", FIRST)
    recent = leads.filter(pl.col("time") >= datetime(2024, 1, 1))

    with pytest.raises(MissingWeatherError, match="download"):
        _forecast(system, recent, _issued(leads))
