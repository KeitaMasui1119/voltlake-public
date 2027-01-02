"""Stage 9's charts. Titles describe; the findings live in the README."""

from __future__ import annotations

from pathlib import Path

import polars as pl

from analysis.jepx import plots as base
from analysis.jepx.plots import BLUE, INK, ORANGE, SUB
from analysis.jepx.plots_models import GRAY, LABELS

NOTE = (
    "出典: Lago et al. (2021) の公開データと予測（doi:10.5281/zenodo.4624804）。"
    "voltlake で加工。"
)
MARKET_NAMES = {
    "NP": "北欧",
    "PJM": "米国 PJM",
    "BE": "ベルギー",
    "FR": "フランス",
    "DE": "ドイツ",
}
METHOD_NAMES = {
    **LABELS,
    "current": "今のモデル",
    "weekday": "前日か先週と同じ",
    "lasso_daily": "LASSO（毎日学習）",
    "lear": "論文の LEAR",
    "dnn": "論文の DNN",
}
COLORS = {"fitted": BLUE, "lear": ORANGE, "dnn": ORANGE}
LEFT, GAP, RIGHT = 0.17, 0.014, 0.98


def _panels(figure: base.Figure, names: list[str]) -> list[base.Axes]:
    width = (RIGHT - LEFT - GAP * (len(names) - 1)) / len(names)
    panels = []
    for position, name in enumerate(names):
        axes = base._axes(figure, LEFT + position * (width + GAP), width, height=0.66)
        axes.set_title(name, loc="left", fontsize=12, color=SUB)
        axes.grid(axis="x")
        axes.tick_params(axis="y", length=0)
        panels.append(axes)
    return panels


def plot_errors(table: pl.DataFrame, path: Path) -> None:
    """Every method's error in each market, as a share of the week-before's."""
    figure = base._figure(
        "5市場での1日先の誤差",
        "平均絶対誤差。「先週の同じ曜日」を1とした比（小さいほど良い）。最後の2年（728日）",
        NOTE,
    )
    order = (
        table.group_by("method")
        .agg(pl.col("relative").mean())
        .sort("relative", descending=True)["method"]
        .to_list()
    )
    markets = table["market"].unique(maintain_order=True).to_list()
    panels = _panels(figure, [MARKET_NAMES[market] for market in markets])
    widest = float(table["relative"].to_numpy().max())
    for market, axes in zip(markets, panels, strict=True):
        share = dict(
            table.filter(pl.col("market") == market)
            .select("method", "relative")
            .iter_rows()
        )
        for position, name in enumerate(order):
            color = COLORS.get(name, GRAY)
            axes.scatter(share[name], position, s=55, color=color, zorder=3)
            if name in COLORS:
                axes.annotate(
                    f"{share[name]:.2f}",
                    (share[name], position),
                    xytext=(8, 0),
                    textcoords="offset points",
                    va="center",
                    fontsize=9,
                    color=INK,
                )
        axes.set_xlim(0.3, max(1.05, widest * 1.05))
        axes.set_yticks(range(len(order)), [METHOD_NAMES[name] for name in order])
        if market != markets[0]:
            axes.set_yticklabels([])
    base._save(figure, path)


def plot_gains(gains: pl.DataFrame, path: Path) -> None:
    """How much the learned weights lower each rival's error."""
    figure = base._figure(
        "「学習した重み」と、ほかの予測との誤差の差",
        "相手の平均絶対誤差に対する割合（%）。右 = 「学習した重み」が良い。線は95%区間",
        NOTE,
    )
    rivals = gains["rival"].unique(maintain_order=True).to_list()
    markets = gains["market"].unique(maintain_order=True).to_list()[::-1]
    titles = [f"対 {METHOD_NAMES[rival]}" for rival in rivals]
    for rival, axes in zip(rivals, _panels(figure, titles), strict=True):
        part = gains.filter(pl.col("rival") == rival)
        for row in part.iter_rows(named=True):
            position = markets.index(row["market"])
            axes.plot(
                [row["low"], row["high"]], [position] * 2, color=BLUE, linewidth=2
            )
            axes.scatter(row["gain"], position, s=55, color=BLUE, zorder=3)
            axes.annotate(
                f"{row['gain']:+.1f}",
                (row["gain"], position),
                xytext=(0, 8),
                textcoords="offset points",
                ha="center",
                fontsize=10,
                color=INK,
            )
        axes.axvline(0, color=SUB, linewidth=1)
        axes.set_ylim(-0.5, len(markets) - 0.3)
        axes.set_yticks(range(len(markets)), [MARKET_NAMES[name] for name in markets])
        if rival != rivals[0]:
            axes.set_yticklabels([])
    base._save(figure, path)
