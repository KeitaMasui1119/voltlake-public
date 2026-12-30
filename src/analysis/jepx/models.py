"""Stage 8: the five models that are averaged, and how each picks its settings.

Every model learns the change from the four-week mean in units of the 28-day
price level, from the same rows. A model picks its settings on the fiscal year
before the one it is judged on, never on that one. The candidates below were
fixed in docs/design/jepx-model-ensemble.md before the results.

No LightGBM model is ever read from a file or text: that is what
GHSA-fhjh-xqqj-cjf5 needs.
"""

from __future__ import annotations

import importlib
import itertools
import warnings
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, replace
from typing import Any, Protocol

import numpy as np
from sklearn.ensemble import ExtraTreesRegressor
from sklearn.exceptions import ConvergenceWarning
from sklearn.linear_model import lasso_path
from sklearn.neural_network import MLPRegressor

from analysis.jepx.forecast import HORIZONS, PRICE_FLOOR, SLOTS
from analysis.jepx.model_days import (
    CALENDAR,
    PRICE,
    WEATHER,
    Rows,
    day_inputs,
    fit_scaler,
)

Setting = Mapping[str, Any]
Predictor = Callable[[Rows], np.ndarray]
# Half of this computer's. LightGBM gets much slower when it has to share them.
THREADS = 8
THREE_YEARS = 3 * 365
EARLY_STOPPING_TREES = 50


def mean_absolute_error(forecast: np.ndarray, rows: Rows) -> float:
    return float(np.abs(forecast - rows.actual).mean())


def _weights(rows: Rows) -> np.ndarray:
    """In proportion to the price level, which makes the errors count in yen."""
    return rows.level / rows.level.mean()


def _held(change: np.ndarray, train: Rows) -> np.ndarray:
    """No forecast goes beyond the largest changes learned from."""
    learned = train.change
    return np.clip(change, learned.min(), learned.max())


class Model(Protocol):
    def settings(self) -> list[Setting]: ...

    def fit(self, train: Rows, setting: Setting) -> Predictor: ...

    def practise(self, train: Rows, practice: Rows) -> list[tuple[Setting, float]]: ...


class _Grid:
    """Score every setting by fitting it once."""

    def settings(self) -> list[Setting]:
        raise NotImplementedError

    def fit(self, train: Rows, setting: Setting) -> Predictor:
        raise NotImplementedError

    def in_practice(self) -> _Grid:
        """A cheaper version of the model that ranks its settings alike."""
        return self

    def practise(self, train: Rows, practice: Rows) -> list[tuple[Setting, float]]:
        model = self.in_practice()
        return [
            (
                setting,
                mean_absolute_error(model.fit(train, setting)(practice), practice),
            )
            for setting in self.settings()
        ]


def _combinations(**choices: Sequence[Any]) -> list[Setting]:
    return [
        dict(zip(choices, values, strict=True))
        for values in itertools.product(*choices.values())
    ]


@dataclass(frozen=True)
class LightGbm(_Grid):
    """Stage 4b's inputs and loss, with the settings it never had chosen."""

    leaves: Sequence[int] = (15, 31, 63)
    leaf_rows: Sequence[int] = (100, 500)
    column_shares: Sequence[float] = (0.6, 1.0)
    max_trees: int = 1000

    def settings(self) -> list[Setting]:
        return _combinations(
            num_leaves=self.leaves,
            min_data_in_leaf=self.leaf_rows,
            feature_fraction=self.column_shares,
        )

    def _parameters(self, setting: Setting) -> dict[str, Any]:
        return {
            "objective": "l1",
            "metric": "l1",
            "learning_rate": 0.05,
            "seed": 0,
            "deterministic": True,
            "force_col_wise": True,
            "feature_pre_filter": False,
            "num_threads": THREADS,
            "verbosity": -1,
            **{name: value for name, value in setting.items() if name != "trees"},
        }

    @staticmethod
    def _inputs(rows: Rows) -> np.ndarray:
        return rows.slots.reshape(-1, rows.slots.shape[2])

    def _dataset(self, rows: Rows, reference: Any = None) -> Any:
        change = (rows.actual - rows.base) / rows.level[:, None]
        return _lightgbm().Dataset(
            self._inputs(rows),
            label=change.ravel(),
            weight=np.repeat(rows.level, SLOTS),
            reference=reference,
            free_raw_data=False,
        )

    def _forecast(self, booster: Any, rows: Rows, trees: int) -> np.ndarray:
        change = booster.predict(self._inputs(rows), num_iteration=trees)
        yen = rows.base + rows.level[:, None] * change.reshape(-1, SLOTS)
        return np.maximum(yen, PRICE_FLOOR)

    def fit(self, train: Rows, setting: Setting) -> Predictor:
        trees = setting.get("trees", self.max_trees)
        booster = _lightgbm().train(
            self._parameters(setting), self._dataset(train), num_boost_round=trees
        )
        return lambda rows: self._forecast(booster, rows, trees)

    def practise(self, train: Rows, practice: Rows) -> list[tuple[Setting, float]]:
        """The practice year also says how many trees to grow."""
        lightgbm = _lightgbm()
        learned = self._dataset(train)
        checked = self._dataset(practice, reference=learned)
        scores = []
        for setting in self.settings():
            booster = lightgbm.train(
                self._parameters(setting),
                learned,
                num_boost_round=self.max_trees,
                valid_sets=[checked],
                callbacks=[
                    lightgbm.early_stopping(EARLY_STOPPING_TREES, verbose=False)
                ],
            )
            trees = booster.best_iteration
            forecast = self._forecast(booster, practice, trees)
            chosen = {**setting, "trees": trees}
            scores.append((chosen, mean_absolute_error(forecast, practice)))
        return scores


def _lightgbm() -> Any:
    """Loaded on use, so that the rest of the analysis runs without it."""
    try:
        return importlib.import_module("lightgbm")
    except ImportError as error:
        raise RuntimeError("run `uv sync --group models` first") from error
    except OSError as error:
        raise RuntimeError(
            "LightGBM needs libgomp.so.1; on Ubuntu: sudo apt install libgomp1"
        ) from error


@dataclass(frozen=True)
class Lasso(_Grid):
    """A linear model per slot and days ahead, close to the literature's LEAR."""

    penalties: Sequence[float] = tuple(np.geomspace(0.03, 0.0003, 8).tolist())
    windows: Sequence[int | None] = (None, THREE_YEARS)

    def settings(self) -> list[Setting]:
        return _combinations(window=self.windows, penalty=self.penalties)

    def _paths(self, train: Rows, penalties: Sequence[float]) -> list[Predictor]:
        """A forecaster per penalty, strongest first."""
        scale = day_inputs(train)
        inputs, change = scale(train), train.change
        fitted = {}
        for horizon in HORIZONS:
            here = train.horizon == horizon
            fitted[horizon] = _lasso_coefficients(
                inputs[here], change[here], _weights(train.where(here)), penalties
            )

        def predictor(index: int) -> Predictor:
            def predict(rows: Rows) -> np.ndarray:
                inputs = scale(rows)
                result = np.empty(rows.base.shape)
                for horizon, (coefficients, intercepts) in fitted.items():
                    here = rows.horizon == horizon
                    result[here] = (
                        inputs[here] @ coefficients[index] + intercepts[index]
                    )
                return rows.to_yen(_held(result, train))

            return predict

        return [predictor(index) for index in range(len(penalties))]

    @staticmethod
    def _recent(train: Rows, window: int | None) -> Rows:
        if window is None:
            return train
        return train.where(train.target > train.target.max() - window)

    def fit(self, train: Rows, setting: Setting) -> Predictor:
        # The path down to the chosen penalty, as practise() walks it.
        path = [p for p in _strongest_first(self.penalties) if p >= setting["penalty"]]
        return self._paths(self._recent(train, setting["window"]), path)[-1]

    def practise(self, train: Rows, practice: Rows) -> list[tuple[Setting, float]]:
        penalties = _strongest_first(self.penalties)
        scores = []
        for window in self.windows:
            predictors = self._paths(self._recent(train, window), penalties)
            for penalty, predict in zip(penalties, predictors, strict=True):
                setting = {"window": window, "penalty": penalty}
                error = mean_absolute_error(predict(practice), practice)
                scores.append((setting, error))
        return scores


def _strongest_first(penalties: Sequence[float]) -> list[float]:
    return sorted(penalties, reverse=True)


def _lasso_coefficients(
    inputs: np.ndarray,
    change: np.ndarray,
    weights: np.ndarray,
    penalties: Sequence[float],
) -> tuple[np.ndarray, np.ndarray]:
    """Per penalty, the coefficients (inputs, slots) and intercepts (slots)."""
    share = weights / weights.sum()
    input_mean, change_mean = share @ inputs, share @ change
    root = np.sqrt(weights / weights.mean())[:, None]
    x = np.asfortranarray((inputs - input_mean) * root)
    y = (change - change_mean) * root
    products = x.T @ y
    # scikit-learn's stubs take the defaults' type, "str", for these two.
    given: dict[str, Any] = {"alphas": np.asarray(penalties), "precompute": x.T @ x}

    def one_slot(slot: int) -> np.ndarray:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", ConvergenceWarning)
            _, path, _ = lasso_path(x, y[:, slot], Xy=products[:, slot], **given)
        return path

    with ThreadPoolExecutor(THREADS) as pool:
        paths = np.stack(list(pool.map(one_slot, range(y.shape[1]))), axis=1)
    coefficients = np.moveaxis(paths, 2, 0)
    return coefficients, change_mean - np.einsum("i,pis->ps", input_mean, coefficients)


@dataclass(frozen=True)
class ExtraTrees(_Grid):
    """Trees grown apart from each other on random splits, and averaged."""

    leaf_rows: Sequence[int] = (20, 100, 300)
    column_shares: Sequence[float] = (0.3, 1.0)
    trees: int = 200
    practice_trees: int = 50
    row_share: float = 0.3

    def settings(self) -> list[Setting]:
        return _combinations(
            min_samples_leaf=self.leaf_rows, max_features=self.column_shares
        )

    def in_practice(self) -> ExtraTrees:
        return replace(self, trees=min(self.trees, self.practice_trees))

    def fit(self, train: Rows, setting: Setting) -> Predictor:
        model = ExtraTreesRegressor(
            n_estimators=self.trees,
            bootstrap=True,
            max_samples=self.row_share,
            n_jobs=THREADS,
            random_state=0,
            **setting,
        )
        width = train.slots.shape[2]
        model.fit(
            train.slots.reshape(-1, width),
            train.change.ravel(),
            sample_weight=np.repeat(_weights(train), SLOTS),
        )

        def predict(rows: Rows) -> np.ndarray:
            change = model.predict(rows.slots.reshape(-1, width))
            return rows.to_yen(_held(change.reshape(-1, SLOTS), train))

        return predict


@dataclass(frozen=True)
class NeuralNet(_Grid):
    """A small network that gives a day's 48 slots at once."""

    layers: Sequence[tuple[int, ...]] = ((32,), (128,))
    penalties: Sequence[float] = (30.0, 100.0, 300.0)
    epochs: Sequence[int] = (30, 100)
    seeds: Sequence[int] = (0, 1, 2, 3, 4)

    def settings(self) -> list[Setting]:
        return _combinations(
            hidden_layer_sizes=self.layers, alpha=self.penalties, max_iter=self.epochs
        )

    def in_practice(self) -> NeuralNet:
        return replace(self, seeds=self.seeds[:1])

    def fit(self, train: Rows, setting: Setting) -> Predictor:
        scale = day_inputs(train)
        inputs = scale(train).astype(np.float32)
        spread = float(train.change.std())
        change = (train.change / spread).astype(np.float32)

        # Training runs the whole number of epochs, a setting of its own.
        options: dict[str, Any] = {
            **setting,
            "batch_size": min(256, len(inputs)),
            "n_iter_no_change": setting["max_iter"],
        }

        def one(seed: int) -> MLPRegressor:
            model = MLPRegressor(random_state=seed, **options)
            with warnings.catch_warnings():
                warnings.simplefilter("ignore", ConvergenceWarning)
                return model.fit(inputs, change, sample_weight=_weights(train))

        models = [one(seed) for seed in self.seeds]

        def predict(rows: Rows) -> np.ndarray:
            inputs = scale(rows).astype(np.float32)
            forecasts = [np.asarray(model.predict(inputs)) for model in models]
            mean = np.mean(forecasts, axis=0)
            return rows.to_yen(_held(mean * spread, train))

        return predict


@dataclass(frozen=True)
class SimilarDays(_Grid):
    """The median change on the past days most like the one asked about."""

    neighbours: Sequence[int] = (10, 30, 100)
    weather_weights: Sequence[float] = (1.0, 3.0)

    def settings(self) -> list[Setting]:
        return _combinations(
            neighbours=self.neighbours, weather_weight=self.weather_weights
        )

    def fit(self, train: Rows, setting: Setting) -> Predictor:
        change = train.change

        def predict(rows: Rows) -> np.ndarray:
            distance = _distances(rows, train, setting["weather_weight"])
            result = np.empty(rows.base.shape)
            for horizon in np.unique(rows.horizon):
                asked = np.flatnonzero(rows.horizon == horizon)
                past = np.flatnonzero(train.horizon == horizon)
                count = min(setting["neighbours"], len(past))
                between = distance(asked, past)
                nearest = np.argpartition(between, count - 1, axis=1)[:, :count]
                result[asked] = np.median(change[past[nearest]], axis=1)
            return rows.to_yen(result)

        return predict


def _distances(
    rows: Rows, train: Rows, weather_weight: float
) -> Callable[[np.ndarray, np.ndarray], np.ndarray]:
    """Mean squared distance per group, the weather's times ``weather_weight``."""
    scalers = {
        name: fit_scaler(train.days[name]) for name in (PRICE, CALENDAR, WEATHER)
    }

    def group(name: str, asked: np.ndarray, past: np.ndarray) -> np.ndarray:
        scale = scalers[name].apply
        left, right = scale(rows.days[name][asked]), scale(train.days[name][past])
        squares = (left**2).sum(1)[:, None] + (right**2).sum(1) - 2 * left @ right.T
        return np.maximum(squares, 0.0) / left.shape[1]

    def between(asked: np.ndarray, past: np.ndarray) -> np.ndarray:
        weather = group(WEATHER, asked, past)
        asked_known = ~np.isnan(rows.days[WEATHER][asked]).any(axis=1)
        known = np.logical_and.outer(
            asked_known, ~np.isnan(train.days[WEATHER][past]).any(axis=1)
        )
        # A day without weather is as far as the average day that has it.
        count = known.sum(axis=1, keepdims=True)
        usual = np.where(known, weather, 0.0).sum(axis=1, keepdims=True)
        usual = usual / np.maximum(count, 1)
        return (
            group(PRICE, asked, past)
            + group(CALENDAR, asked, past)
            + weather_weight * np.where(known, weather, usual)
        )

    return between


MEMBERS: Mapping[str, Model] = {
    "lightgbm": LightGbm(),
    "lasso": Lasso(),
    "extra_trees": ExtraTrees(),
    "neural_net": NeuralNet(),
    "similar_days": SimilarDays(),
}


@dataclass(frozen=True)
class YearForecast:
    """One fiscal year's forecasts, and the practice that chose the setting."""

    setting: Setting
    practice: list[tuple[Setting, float]]
    rows: Rows
    forecast: np.ndarray
    predict: Predictor


def forecast_year(
    model: Model, rows: Rows, practice_start: int, start: int, end: int
) -> YearForecast:
    """Choose on ``practice_start..start-1``, learn up to ``start``, then forecast."""
    target = rows.target
    scores = model.practise(
        rows.where(target < practice_start),
        rows.where((target >= practice_start) & (target < start)),
    )
    setting = min(scores, key=lambda score: score[1])[0]
    predict = model.fit(rows.where(target < start), setting)
    asked = rows.where((target >= start) & (target <= end))
    return YearForecast(setting, scores, asked, predict(asked), predict)
