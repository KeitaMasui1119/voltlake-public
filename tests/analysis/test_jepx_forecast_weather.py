"""Stage 4b: the level-scaled and weather models of the week-ahead forecast."""

from __future__ import annotations

from datetime import date, datetime, timedelta

import numpy as np
import polars as pl
import pytest
from _jepx_synthetic import prices

from analysis.jepx.forecast import (
    PRICE_FEATURE_COUNT,
    PriceGrid,
    build_samples,
    price_grid,
)
from analysis.jepx.forecast_weather import (
    CANDIDATE,
    COMPARED,
    compare,
    gain_interval,
    is_adopted,
    model_inputs,
    recent_level,
    run_forecast_weather,
    weather_features,
    with_spikes,
)
from analysis.jepx.load import system_prices
from analysis.jepx.weather import POINTS
from analysis.jepx.weather_leads import LEAD_VARIABLES, LEADS

FAST = {"max_iter": 5, "min_samples_leaf": 20}


@pytest.fixture(scope="module")
def grid() -> PriceGrid:
    return price_grid(system_prices(prices(date(2022, 1, 1), date(2024, 5, 31))))


@pytest.fixture(scope="module")
def weather(grid: PriceGrid) -> dict[int, np.ndarray]:
    rng = np.random.default_rng(0)
    shape = (len(grid.days), 48, len(LEAD_VARIABLES))
    return {lead: rng.normal(size=shape) for lead in LEADS}


@pytest.fixture(scope="module")
def predictions(grid: PriceGrid, weather: dict[int, np.ndarray]) -> pl.DataFrame:
    return compare(
        grid, weather, first_test_year=2023, train_start=date(2022, 4, 1), params=FAST
    )


def test_the_level_is_the_mean_of_28_days_through_the_origin(grid: PriceGrid) -> None:
    level = recent_level(grid.prices)

    assert level[100] == pytest.approx(grid.prices[73:101].mean())
    assert np.isnan(level[:27]).all()


def test_a_horizon_reads_the_forecast_issued_one_day_earlier_still(
    grid: PriceGrid, weather: dict[int, np.ndarray]
) -> None:
    samples = build_samples(grid, 100, 100, 107)

    features = weather_features(weather, samples)

    width = len(LEAD_VARIABLES)
    for horizon in range(1, 7):
        rows = samples.horizon == horizon
        target, lead = 100 + horizon, weather[horizon + 1]
        reference = np.mean([lead[target - 7 * k] for k in (1, 2, 3, 4)], axis=0)
        np.testing.assert_allclose(features[rows][:, :width], lead[target])
        np.testing.assert_allclose(
            features[rows][:, width:], lead[target] - reference, atol=1e-12
        )


def test_seven_days_ahead_has_no_weather(
    grid: PriceGrid, weather: dict[int, np.ndarray]
) -> None:
    samples = build_samples(grid, 100, 100, 107)

    features = weather_features(weather, samples)

    assert np.isnan(features[samples.horizon == 7]).all()
    assert np.isfinite(features[samples.horizon < 7]).all()


def test_nothing_after_the_cutoff_reaches_the_inputs(
    grid: PriceGrid, weather: dict[int, np.ndarray]
) -> None:
    """Prices after the origin and forecasts issued on or after it change nothing."""
    origin = 100
    later_prices = grid.prices.copy()
    later_prices[origin + 1 :] = 999.0
    later_weather = {lead: values.copy() for lead, values in weather.items()}
    for lead, values in later_weather.items():
        # Issued on day (target - lead), so from the origin day on it is too late.
        values[origin + lead :] = 999.0

    before = build_samples(grid, origin, origin, origin + 7)
    after = build_samples(
        PriceGrid(grid.days, later_prices), origin, origin, origin + 7
    )

    np.testing.assert_array_equal(
        model_inputs(before, recent_level(grid.prices), weather),
        model_inputs(after, recent_level(later_prices), later_weather),
    )
    assert not np.array_equal(before.actual, after.actual)


def test_only_the_price_features_are_scaled(grid: PriceGrid) -> None:
    samples = build_samples(grid, 100, 100, 107)
    level = recent_level(grid.prices)

    inputs = model_inputs(samples, level, None)

    split = samples.features.shape[1] - PRICE_FEATURE_COUNT
    np.testing.assert_allclose(inputs[:, :split], samples.features[:, :split])
    np.testing.assert_allclose(
        inputs[:, split:] * level[100], samples.features[:, split:], rtol=1e-6
    )


def test_every_method_is_scored_on_the_same_rows(predictions: pl.DataFrame) -> None:
    days = (date(2024, 5, 31) - date(2023, 4, 1)).days + 1

    assert predictions.height == days * 7 * 48
    assert set(COMPARED) <= set(predictions.columns)
    assert predictions.select(COMPARED).null_count().sum_horizontal().item() == 0
    assert predictions["fy"].unique().sort().to_list() == [2023, 2024]
    assert predictions.filter(pl.col(CANDIDATE) < 0.01).is_empty()


def test_the_seven_day_mean_ends_at_the_origin(
    grid: PriceGrid, predictions: pl.DataFrame
) -> None:
    target = date(2023, 6, 10)
    row = predictions.filter(
        (pl.col("day") == target) & (pl.col("h") == 3) & (pl.col("slot") == 20)
    )
    origin = grid.days.index(target) - 3

    assert row["avg7d"].item() == pytest.approx(
        grid.prices[origin - 6 : origin + 1, 19].mean()
    )


def test_the_scaled_model_follows_a_price_level_it_never_saw() -> None:
    """Doubling every price doubles the scaled model's forecast."""
    base = price_grid(system_prices(prices(date(2022, 1, 1), date(2023, 5, 31))))
    doubled = PriceGrid(base.days, base.prices * 2)
    options = {"first_test_year": 2023, "train_start": date(2022, 4, 1)}

    single = compare(base, {}, params=FAST, **options)
    double = compare(doubled, {}, params=FAST, **options)

    np.testing.assert_allclose(double["scaled"], single["scaled"] * 2, rtol=1e-6)


def _scored(errors: dict[str, float]) -> pl.DataFrame:
    """Four weeks at one day ahead in two years, each method off by its error."""
    rows = [
        {"day": date(year, 4, 1) + timedelta(days=i), "h": 1, "slot": slot, "fy": year}
        for year in (2025, 2026)
        for i in range(28)
        for slot in range(1, 49)
    ]
    actual = [float(row["slot"]) for row in rows]
    return pl.DataFrame(rows).with_columns(
        pl.Series("actual", actual),
        *(
            pl.Series(name, [value + errors.get(name, 3.0) for value in actual])
            for name in COMPARED
        ),
    )


def test_spikes_are_the_dearest_twentieth_of_each_year() -> None:
    flagged = with_spikes(_scored({}))

    assert flagged.filter("spike")["slot"].unique().sort().to_list() == [46, 47, 48]
    assert flagged.group_by("fy").agg(pl.col("spike").sum())["spike"].to_list() == [
        84,
        84,
    ]


def test_the_gain_is_the_drop_in_mean_absolute_error() -> None:
    frame = _scored({"current": 2.0, CANDIDATE: 1.5})

    gain, low, high = gain_interval(frame, "current", CANDIDATE)

    assert (gain, low, high) == pytest.approx((0.5, 0.5, 0.5))


def test_the_gain_interval_widens_with_uneven_weeks() -> None:
    frame = _scored({"current": 2.0}).with_columns(
        (pl.col("actual") + pl.col("day").dt.day() / 10).alias(CANDIDATE)
    )

    gain, low, high = gain_interval(frame.filter(fy=2025), "current", CANDIDATE)

    assert low < gain < high


def test_the_candidate_must_beat_every_method_in_every_year() -> None:
    better = _scored({CANDIDATE: 1.0})
    one_bad_year = better.with_columns(
        pl.when(pl.col("fy") == 2026)
        .then(pl.col("actual") + 0.5)
        .otherwise(pl.col("avg7d"))
        .alias("avg7d")
    )

    assert is_adopted(better)
    assert not is_adopted(one_bad_year)
    assert not is_adopted(_scored({CANDIDATE: 3.0}))


@pytest.mark.parametrize("year", [2025, 2026])
def test_one_year_alone_decides_nothing(year: int) -> None:
    better = _scored({CANDIDATE: 1.0})

    assert is_adopted(better.filter(pl.col("fy") == year)) is None


def test_the_report_names_every_table() -> None:
    first, last = date(2022, 1, 1), date(2023, 5, 31)
    start = datetime(2022, 1, 1)
    hours = ((last - first).days + 2) * 24
    leads = pl.concat(
        pl.DataFrame(
            {
                "area_name": [area] * hours,
                "lead": [lead] * hours,
                "time": [start + timedelta(hours=i) for i in range(hours)],
                **{
                    name: [float(i % 24) for i in range(hours)]
                    for name in LEAD_VARIABLES
                },
            }
        )
        for area in POINTS
        for lead in LEADS
    )

    text = run_forecast_weather(
        prices(first, last),
        leads,
        first_test_year=2023,
        train_start=date(2022, 4, 1),
        params=FAST,
    )

    for title in ("by horizon", "spike", "gain", "adopted: undecided"):
        assert title in text
