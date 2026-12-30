"""Stage 8: averaging the models, and which of them may be the best."""

from __future__ import annotations

import numpy as np
import pytest

from analysis.jepx.ensemble import (
    MIN_KNOWN_DAYS,
    confidence_set,
    every_average,
    fitted_weights,
    recent_weights,
    weighted,
)

DAYS, HORIZONS, SLOTS = 120, 7, 48


@pytest.fixture
def actual() -> np.ndarray:
    return np.random.default_rng(0).uniform(5, 15, (DAYS, HORIZONS, SLOTS))


def _with_noise(actual: np.ndarray, sizes: tuple[float, ...]) -> np.ndarray:
    rng = np.random.default_rng(1)
    return np.stack([actual + rng.normal(0, size, actual.shape) for size in sizes])


def test_recent_weights_are_shares_that_favour_the_closer_model(
    actual: np.ndarray,
) -> None:
    weights = recent_weights(_with_noise(actual, (1.0, 2.0)), actual)

    assert weights.shape == (2, DAYS, HORIZONS)
    assert (weights >= 0).all()
    np.testing.assert_allclose(weights.sum(axis=0), 1.0)
    # Half the error earns twice the weight.
    assert weights[0, -1] == pytest.approx(np.full(HORIZONS, 2 / 3), abs=0.02)


def test_recent_weights_are_equal_until_enough_days_are_known(
    actual: np.ndarray,
) -> None:
    weights = recent_weights(_with_noise(actual, (1.0, 5.0)), actual)

    for horizon in range(1, HORIZONS + 1):
        # Known at the origin of target t are the targets through t - horizon.
        first = MIN_KNOWN_DAYS + horizon - 1
        assert weights[0, first - 1, horizon - 1] == pytest.approx(0.5)
        assert weights[0, first, horizon - 1] > 0.6


def test_recent_weights_do_not_read_past_the_origin(actual: np.ndarray) -> None:
    forecasts = _with_noise(actual, (1.0, 2.0))
    target = 80
    before = recent_weights(forecasts, actual)

    for horizon in range(1, HORIZONS + 1):
        changed = actual.copy()
        changed[target - horizon + 1 :] += 100.0
        after = recent_weights(forecasts, changed)
        np.testing.assert_array_equal(
            before[:, target, horizon - 1], after[:, target, horizon - 1]
        )


def test_fitted_weights_find_the_mix_the_price_was_made_of(actual: np.ndarray) -> None:
    rng = np.random.default_rng(2)
    parts = rng.uniform(5, 15, (3, *actual.shape))
    mixed = 0.7 * parts[0] + 0.3 * parts[2]

    weights = fitted_weights(parts, mixed)

    assert weights.shape == (3, HORIZONS)
    expected = np.array([0.7, 0.0, 0.3])
    np.testing.assert_allclose(weights, np.tile(expected[:, None], 7), atol=1e-6)


def test_fitted_weights_never_go_below_zero(actual: np.ndarray) -> None:
    forecasts = np.stack([actual + 1.0, actual + 2.0])

    weights = fitted_weights(forecasts, actual)

    # Without the limits, 2 x the first minus the second would be perfect.
    np.testing.assert_allclose(weights, [[1.0] * 7, [0.0] * 7], atol=1e-6)


def test_weights_apply_per_day_and_per_horizon(actual: np.ndarray) -> None:
    forecasts = np.stack([np.zeros(actual.shape), np.ones(actual.shape)])
    by_horizon = np.stack([np.linspace(0, 1, 7), np.linspace(1, 0, 7)])

    combined = weighted(forecasts, by_horizon)

    np.testing.assert_allclose(combined[5, :, 0], np.linspace(1, 0, 7))


def test_every_average_covers_every_choice_of_models(actual: np.ndarray) -> None:
    forecasts = np.stack([actual + shift for shift in (1.0, -1.0, 4.0)])

    table = every_average(("a", "b", "c"), forecasts, actual)

    assert len(table) == 7
    by_models = {tuple(row["models"]): row["mae"] for row in table.to_dicts()}
    assert by_models[("a",)] == pytest.approx(1.0)
    assert by_models[("a", "b")] == pytest.approx(0.0)
    assert by_models[("b", "c")] == pytest.approx(1.5)


def test_the_confidence_set_drops_a_clearly_worse_model() -> None:
    rng = np.random.default_rng(3)
    shared = rng.gamma(2.0, 1.0, 364)
    losses = {
        "good": shared + rng.normal(0, 0.1, 364),
        "as good": shared + rng.normal(0, 0.1, 364),
        "worse": shared + 0.5 + rng.normal(0, 0.1, 364),
    }

    table = confidence_set(losses)

    kept = table.filter(table["kept"])["method"].to_list()
    assert set(kept) == {"good", "as good"}
    assert table.filter(table["method"] == "worse")["p"].item() < 0.01


def test_the_confidence_set_seldom_drops_one_of_equals() -> None:
    """At 90% it may lose a model as good as the rest in about one case in ten."""
    dropped = 0
    for seed in range(60):
        rng = np.random.default_rng(seed)
        losses = {name: rng.normal(1, 0.3, 252) for name in "abcd"}
        dropped += int(not confidence_set(losses, draws=400)["kept"].all())

    assert dropped <= 14


def test_the_confidence_set_keeps_everything_when_nothing_differs() -> None:
    same = np.random.default_rng(0).normal(1, 0.1, 70)

    table = confidence_set({"a": same, "b": same.copy()})

    assert table["kept"].all()
