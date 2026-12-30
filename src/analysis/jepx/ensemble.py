"""Stage 8: ways to average the models, and the Model Confidence Set.

Forecasts are shaped (models, target days, days ahead, slots) and prices the
same without the models. Weights use only errors known by 00:00 JST of the
origin day. See docs/design/jepx-model-ensemble.md.
"""

from __future__ import annotations

import itertools
from collections.abc import Mapping, Sequence

import numpy as np
import polars as pl
from scipy.optimize import linprog

RECENT_DAYS = 56
MIN_KNOWN_DAYS = 28
CONFIDENCE = 0.90
DAYS_IN_BLOCK = 7
DRAWS = 4000


def recent_weights(forecasts: np.ndarray, actual: np.ndarray) -> np.ndarray:
    """Shares in proportion to 1 / the error over the last 56 known target days.

    Shaped (models, target days, days ahead). Equal while fewer than 28 days are
    known. A target t, h days ahead, has its origin at t - h.
    """
    models, days, horizons, _ = forecasts.shape
    errors = np.abs(forecasts - actual).mean(axis=3)
    weights = np.full((models, days, horizons), 1 / models)
    for day, ahead in itertools.product(range(days), range(horizons)):
        end = max(0, day - ahead)  # the origin, day - ahead - 1, is known
        known = errors[:, max(0, end - RECENT_DAYS) : end, ahead]
        if known.shape[1] >= MIN_KNOWN_DAYS:
            inverse = 1 / np.maximum(known.mean(axis=1), 1e-9)
            weights[:, day, ahead] = inverse / inverse.sum()
    return weights


def _least_error_weights(forecasts: np.ndarray, actual: np.ndarray) -> np.ndarray:
    """Weights of at least 0 that add up to 1 and give the least absolute error.

    Solved through the dual linear program: one unknown between -1 and 1 per
    row, one limit per model. The weights are what those limits cost.
    """
    models, rows = forecasts.shape
    solution = linprog(
        -np.concatenate([actual, [1.0]]),
        A_ub=np.hstack([forecasts, np.ones((models, 1))]),
        b_ub=np.zeros(models),
        bounds=[(-1, 1)] * rows + [(None, None)],
        method="highs",
    )
    if not solution.success:
        raise RuntimeError(f"no weights found: {solution.message}")
    weights = np.maximum(-solution.ineqlin.marginals, 0.0)
    return weights / weights.sum()


def fitted_weights(forecasts: np.ndarray, actual: np.ndarray) -> np.ndarray:
    """Per days ahead, the weights that were best over these days (models, 7)."""
    models, _, horizons, _ = forecasts.shape
    return np.stack(
        [
            _least_error_weights(
                forecasts[:, :, ahead].reshape(models, -1), actual[:, ahead].ravel()
            )
            for ahead in range(horizons)
        ],
        axis=1,
    )


def weighted(forecasts: np.ndarray, weights: np.ndarray) -> np.ndarray:
    """Mix with weights per days ahead, or per target day and days ahead."""
    letters = "mh" if weights.ndim == 2 else "mdh"
    return np.einsum(f"mdhs,{letters}->dhs", forecasts, weights)


def every_average(
    names: Sequence[str], forecasts: np.ndarray, actual: np.ndarray
) -> pl.DataFrame:
    """The error of the plain average of every choice of one or more models."""
    choices = [
        choice
        for size in range(1, len(names) + 1)
        for choice in itertools.combinations(range(len(names)), size)
    ]
    return pl.DataFrame(
        {
            "models": [[names[index] for index in choice] for choice in choices],
            "size": [len(choice) for choice in choices],
            "mae": [
                float(np.abs(forecasts[list(choice)].mean(axis=0) - actual).mean())
                for choice in choices
            ],
        }
    )


def confidence_set(
    losses: Mapping[str, np.ndarray], draws: int = DRAWS
) -> pl.DataFrame:
    """The Model Confidence Set of Hansen, Lunde and Nason, by the largest gap.

    ``losses`` holds one mean absolute error per day. While the methods left
    differ by more than chance, the worst is dropped. ``p`` is the chance of such
    a gap among equals when a method was the worst; below 0.10 it is dropped.
    Whole weeks are resampled, because errors of nearby days are alike.
    """
    names = list(losses)
    daily = np.stack([losses[name] for name in names])
    weeks = daily.shape[1] // DAYS_IN_BLOCK
    blocks = daily[:, : weeks * DAYS_IN_BLOCK].reshape(len(names), weeks, -1).mean(2)
    picks = np.random.default_rng(0).integers(0, weeks, (draws, weeks))
    resampled = blocks[:, picks].mean(axis=2)  # (methods, draws)
    mean = blocks.mean(axis=1)

    left, p_values, p_so_far = list(range(len(names))), {}, 0.0
    while len(left) > 1:
        gap = mean[left] - mean[left].mean()
        spread = resampled[left] - resampled[left].mean(axis=0) - gap[:, None]
        error = np.maximum(np.sqrt((spread**2).mean(axis=1)), 1e-12)
        largest = (gap / error).max()
        by_chance = (spread / error[:, None]).max(axis=0)
        p_so_far = max(p_so_far, float((by_chance >= largest).mean()))
        worst = left[int(np.argmax(gap / error))]
        p_values[worst] = p_so_far
        left.remove(worst)
    p_values[left[0]] = 1.0
    return pl.DataFrame(
        {
            "method": names,
            "mae": daily.mean(axis=1),
            "p": [p_values[index] for index in range(len(names))],
        }
    ).with_columns((pl.col("p") >= 1 - CONFIDENCE).alias("kept"))
