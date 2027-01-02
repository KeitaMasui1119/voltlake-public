"""Stage 8's charts. Titles describe; the findings live in the README."""

from __future__ import annotations

from collections.abc import Sequence
from pathlib import Path

import numpy as np
import polars as pl
from matplotlib.colors import LinearSegmentedColormap

from analysis.jepx.plots import (
    BLUE,
    BLUES,
    INK,
    ORANGE,
    SUB,
    _axes,
    _figure,
    _save,
    _two_years,
)

NOTE = "出典: JEPX スポット市場、Open-Meteo.com（CC BY 4.0）。voltlake で加工。"
LABELS = {
    "naive": "先週の同じ曜日",
    "avg4w": "直近4週の平均",
    "avg7d": "直近7日の平均",
    "persistence": "前日と同じ",
    "current": "段階4のモデル",
    "prophet": "Prophet",
    "scaled_weather": "今のモデル",
    "lightgbm": "LightGBM",
    "lasso": "LASSO 回帰",
    "extra_trees": "ExtraTrees",
    "neural_net": "ニューラルネット",
    "similar_days": "似た日",
    "mean": "5つの単純平均",
    "median": "5つの中央値",
    "recent": "最近の成績で重み",
    "fitted": "学習した重み",
}
WINDOW_LABELS = {
    **LABELS,
    "lasso": "LASSO（年に1回学習）",
    "lasso_3y_once": "LASSO（年1回、罰則変更）",
    "lasso_56": "LASSO（毎日、直近56日）",
    "lasso_84": "LASSO（毎日、直近84日）",
    "lasso_3y": "LASSO（毎日、直近3年）",
    "lasso_all": "LASSO（毎日、全期間）",
    "window_mean": "毎日学習の4つの平均",
    "fitted": "学習した重み（5つ）",
    "fitted_daily": "5つ＋全期間",
    "fitted_short": "5つ＋56日＋84日",
}
MEAN, CURRENT = "mean", "scaled_weather"
GRAY = "#a8a8a8"
# Blue where a model is closer than the one in use, orange where it is further.
BETTER_WORSE = LinearSegmentedColormap.from_list(
    "better_worse", ["#1757ac", "#6aabf1", "#eeeeee", "#f6a27a", "#c4481a"]
)
EMPHASIS = {MEAN: BLUE, CURRENT: ORANGE}


def plot_model_errors(kept: pl.DataFrame, period: str, path: Path) -> None:
    """Every method's day-ahead error, and whether it may be the best."""
    figure = _figure(
        "モデルごとの1日先の誤差",
        f"30分コマの平均絶対誤差（円/kWh、小さいほど良い）。{period}",
        f"塗りつぶし = 一番良い可能性が残る（Model Confidence Set、90%）。{NOTE}",
    )
    years = sorted(kept["fy"].unique())
    # One order for both panels: by the mean of the error relative to the model in use.
    used = kept.filter(pl.col("method") == CURRENT).select("fy", used="mae")
    order = (
        kept.join(used, on="fy")
        .group_by("method")
        .agg((pl.col("mae") / pl.col("used")).mean().alias("relative"))
        .sort("relative", descending=True)["method"]
        .to_list()
    )
    for year, axes in _two_years(figure, years, 0.17):
        rows = {
            row["method"]: row
            for row in kept.filter(pl.col("fy") == year).iter_rows(named=True)
        }
        for position, name in enumerate(order):
            color = EMPHASIS.get(name, GRAY)
            axes.scatter(
                rows[name]["mae"],
                position,
                s=70,
                facecolor=color if rows[name]["kept"] else "white",
                edgecolor=color,
                linewidth=2,
                zorder=3,
            )
        for name in (MEAN, CURRENT):
            axes.annotate(
                f"{rows[name]['mae']:.2f}",
                (rows[name]["mae"], order.index(name)),
                xytext=(9, 0),
                textcoords="offset points",
                va="center",
                fontsize=10,
                color=INK,
            )
        axes.set_yticks(range(len(order)), [LABELS[name] for name in order])
        axes.set_xlim(0, max(row["mae"] for row in rows.values()) * 1.12)
        axes.grid(axis="x")
        axes.tick_params(axis="y", length=0)
        if year != years[0]:
            axes.set_yticklabels([])
    _save(figure, path)


def plot_model_hours(by_hour: pl.DataFrame, period: str, path: Path) -> None:
    """Per three hours, each model's error against the model in use."""
    figure = _figure(
        "時間帯ごとの、今のモデルとの誤差の差",
        f"1日先の平均絶対誤差の差（%）。青 = 小さい、橙 = 大きい。{period}",
        NOTE,
    )
    shown = ("persistence", "lightgbm", "lasso", "extra_trees", "neural_net")
    rows = [*shown, "similar_days", MEAN]
    years = sorted(by_hour["fy"].unique())
    hours = sorted(by_hour["from_hour"].unique())
    limit = 40.0
    for year, axes in _two_years(figure, years, 0.17):
        part = by_hour.filter(pl.col("fy") == year).sort("from_hour")
        used = part[f"mae_{CURRENT}"].to_numpy()
        values = np.stack(
            [(part[f"mae_{name}"].to_numpy() / used - 1) * 100 for name in rows]
        )
        axes.imshow(values, cmap=BETTER_WORSE, vmin=-limit, vmax=limit, aspect="auto")
        for (row, column), value in np.ndenumerate(values):
            axes.text(
                column,
                row,
                f"{round(value) or 0:+d}",
                ha="center",
                va="center",
                fontsize=9,
                color="white" if abs(value) > limit * 0.75 else INK,
            )
        axes.set_xticks(range(len(hours)), [f"{hour}時" for hour in hours], fontsize=10)
        axes.set_yticks(range(len(rows)), [LABELS[name] for name in rows])
        axes.set_xticks(np.arange(-0.5, len(hours)), minor=True)
        axes.set_yticks(np.arange(-0.5, len(rows)), minor=True)
        axes.grid(which="minor", color="white", linewidth=2)
        axes.tick_params(which="both", length=0)
        axes.spines[:].set_visible(False)
        if year != years[0]:
            axes.set_yticklabels([])
    _save(figure, path)


def plot_model_correlation(
    names: Sequence[str], correlation: np.ndarray, period: str, path: Path
) -> None:
    """How alike the members' errors are; the less, the more averaging helps."""
    figure = _figure(
        "モデルどうしの外れ方の似かた",
        f"1日先の誤差の順位相関（1 = 同じように外れる）。年度ごとの平均。{period}",
        NOTE,
    )
    axes = _axes(figure, left=0.2, width=0.62, height=0.68)
    lower = np.ma.masked_where(np.triu(np.ones(correlation.shape), 1) > 0, correlation)
    axes.imshow(lower, cmap=BLUES, vmin=0.4, vmax=1, aspect="auto")
    for row in range(len(names)):
        for column in range(row + 1):
            value = correlation[row, column]
            axes.text(
                column,
                row,
                f"{value:.2f}",
                ha="center",
                va="center",
                color="white" if value > 0.75 else INK,
            )
    labels = [LABELS[name] for name in names]
    axes.set_xticks(range(len(names)), labels)
    axes.set_yticks(range(len(names)), labels)
    axes.tick_params(length=0)
    axes.spines[:].set_visible(False)
    _save(figure, path)


def plot_every_average(
    averages: pl.DataFrame, kept: pl.DataFrame, period: str, path: Path
) -> None:
    """The error of each of the 31 averages, by how many models are in it."""
    figure = _figure(
        "いくつのモデルを混ぜると、誤差はどうなるか",
        f"5つから選ぶ31通りの単純平均の、1日先の平均絶対誤差（円/kWh）。{period}",
        f"灰色の線 = その数の組み合わせの平均。{NOTE}",
    )
    years = sorted(averages["fy"].unique())
    whole = max(averages["size"].to_list())
    for year, axes in _two_years(figure, years, 0.09):
        part = averages.filter(pl.col("fy") == year)
        used = kept.filter((pl.col("fy") == year) & (pl.col("method") == CURRENT))
        line = used["mae"].item()
        axes.axhline(line, color=ORANGE, linewidth=2)
        axes.annotate(
            f"今のモデル {line:.2f}",
            (0.55, line),
            xytext=(0, 5),
            textcoords="offset points",
            fontsize=10,
            color=SUB,
        )
        middle = part.group_by("size").agg(pl.col("mae").mean()).sort("size")
        axes.plot(middle["size"], middle["mae"], color="#cccccc", linewidth=2, zorder=1)
        for size, color in ((None, GRAY), (whole, BLUE)):
            here = part.filter(
                pl.col("size") == size if size else pl.col("size") < whole
            )
            axes.scatter(
                here["size"],
                here["mae"],
                s=55,
                color=color,
                edgecolor="white",
                zorder=3,
            )
        everything = part.filter(pl.col("size") == whole)["mae"].item()
        axes.annotate(
            f"5つ全部 {everything:.2f}",
            (whole, everything),
            xytext=(0, -18),
            textcoords="offset points",
            ha="center",
            fontsize=10,
            color=INK,
        )
        axes.set_xlim(0.5, whole + 0.5)
        axes.set_xticks(range(1, whole + 1))
        axes.set_xlabel("混ぜたモデルの数")
        axes.grid(axis="y")
    _save(figure, path)


def plot_short_windows(errors: pl.DataFrame, period: str, path: Path) -> None:
    """Every method's day-ahead error, with the judged pair in colour."""
    figure = _figure(
        "短い期間で学習した LASSO を足した場合の、1日先の誤差",
        f"30分コマの平均絶対誤差（円/kWh、小さいほど良い）。{period}",
        NOTE,
    )
    years = sorted(errors["fy"].unique())
    usual = pl.col("mae").mean().over("fy")
    order = (
        errors.with_columns((pl.col("mae") / usual).alias("relative"))
        .group_by("method")
        .agg(pl.col("relative").mean())
        .sort("relative", "method", descending=True)["method"]
        .to_list()
    )
    emphasis = {"fitted_short": BLUE, "fitted": ORANGE}
    for year, axes in _two_years(figure, years, 0.24):
        part = errors.filter(pl.col("fy") == year)
        sizes = dict(part.select("method", "mae").iter_rows())
        for position, name in enumerate(order):
            axes.scatter(
                sizes[name], position, s=70, color=emphasis.get(name, GRAY), zorder=3
            )
            axes.annotate(
                f"{sizes[name]:.3f}",
                (sizes[name], position),
                xytext=(9, 0),
                textcoords="offset points",
                va="center",
                fontsize=10,
                color=INK if name in emphasis else SUB,
            )
        axes.set_yticks(range(len(order)), [WINDOW_LABELS[name] for name in order])
        low, high = min(sizes.values()), max(sizes.values())
        margin = max(high - low, 0.05)
        axes.set_xlim(low - 0.15 * margin, high + 0.35 * margin)
        axes.grid(axis="x")
        axes.tick_params(axis="y", length=0)
        if year != years[0]:
            axes.set_yticklabels([])
    _save(figure, path)
