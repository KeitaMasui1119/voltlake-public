"""The charts. Titles describe; the findings live in the README.

Built on ``Figure`` rather than pyplot, so no display backend is involved.
"""

from __future__ import annotations

import logging
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from datetime import date
from pathlib import Path
from typing import Any

import matplotlib
import numpy as np
import polars as pl
from matplotlib import font_manager
from matplotlib.axes import Axes
from matplotlib.colors import LinearSegmentedColormap
from matplotlib.figure import Figure

from analysis.jepx.areas import BORDERS

logger = logging.getLogger(__name__)

# Meiryo as WSL sees the Windows fonts. Elsewhere the Japanese labels fall back.
FONT_FILES = (
    Path("/mnt/c/Windows/Fonts/meiryo.ttc"),
    Path("/mnt/c/Windows/Fonts/meiryob.ttc"),
)
INK, SUB, GRID = "#191919", "#666666", "#e8e8e8"
BLUE, ORANGE, GREEN, YELLOW, RED = (
    "#257de0",
    "#f47230",
    "#00b894",
    "#f2a600",
    "#ec4647",
)
BLUES = LinearSegmentedColormap.from_list(
    "blues", ["#f4f8fe", "#b6d5f8", "#6aabf1", "#257de0", "#1757ac", "#0e3d7e"]
)
AREA_NAMES = {
    "hokkaido": "北海道",
    "tohoku": "東北",
    "tokyo": "東京",
    "chubu": "中部",
    "hokuriku": "北陸",
    "kansai": "関西",
    "chugoku": "中国",
    "shikoku": "四国",
    "kyushu": "九州",
}
METHOD_STYLES = (
    ("naive", "先週の同じ曜日", GREEN),
    ("avg4w", "直近4週の平均", ORANGE),
    ("persistence", "起点日の同じコマ", YELLOW),
    ("model", "機械学習モデル", BLUE),
)
SOURCE_NOTE = "出典: JEPX スポット市場（voltlake Gold）。"
FORECAST_NOTE = "入力は過去の価格と暦だけ。需要・天気・燃料価格は使っていない。"
HOURS = [slot / 2 for slot in range(48)]
WEEKDAYS = "月火水木金土日"


@contextmanager
def style() -> Iterator[None]:
    rc: dict[Any, Any] = {
        "font.size": 12,
        "text.color": INK,
        "axes.labelcolor": SUB,
        "xtick.color": SUB,
        "ytick.color": SUB,
        "axes.spines.top": False,
        "axes.spines.right": False,
        "axes.edgecolor": "#cccccc",
        "grid.color": GRID,
        "axes.axisbelow": True,
    }
    if all(path.exists() for path in FONT_FILES):
        for path in FONT_FILES:
            font_manager.fontManager.addfont(path)
        rc["font.family"] = "Meiryo"
    else:
        logger.warning("Meiryo not found: Japanese labels may not render")
    with matplotlib.rc_context(rc):
        yield


def _figure(title: str, subtitle: str, note: str) -> Figure:
    figure = Figure(figsize=(10, 6.4))
    figure.text(0.02, 0.975, title, fontsize=16, fontweight="bold", va="top")
    figure.text(0.02, 0.912, subtitle, fontsize=11, color=SUB, va="top")
    figure.text(0.02, 0.015, note, fontsize=9, color=SUB)
    return figure


def _axes(
    figure: Figure, left: float = 0.09, width: float = 0.87, height: float = 0.65
) -> Axes:
    return figure.add_axes((left, 0.14, width, height))


def _legend(axes: Axes, bottom: float = 1.0) -> None:
    axes.legend(frameon=False, loc="lower left", bbox_to_anchor=(0, bottom), ncol=4)


def _save(figure: Figure, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    figure.savefig(path, dpi=130)


def plot_price_heatmap(medians: pl.DataFrame, path: Path) -> None:
    years = medians["fy"].unique().sort().to_list()
    grid = np.full((len(years), 48), np.nan)
    for row in medians.iter_rows(named=True):
        grid[years.index(row["fy"]), row["time_code"] - 1] = row["price"]
    figure = _figure(
        "年度と時刻ごとのシステムプライス",
        f"30分コマごとの中央値。FY{years[0]}〜FY{years[-1]}",
        SOURCE_NOTE,
    )
    axes = _axes(figure, 0.09, 0.78)
    image = axes.imshow(
        grid,
        aspect="auto",
        cmap=BLUES,
        vmin=0,
        vmax=30,
        extent=(0, 24, len(years), 0),
        interpolation="nearest",
    )
    axes.set_yticks([i + 0.5 for i in range(len(years))], [str(y) for y in years])
    axes.tick_params(axis="y", labelsize=9, length=0)
    axes.set_xticks(range(0, 25, 3))
    axes.set_xlabel("受渡時刻（時）")
    bar = figure.colorbar(image, cax=figure.add_axes((0.9, 0.14, 0.022, 0.65)))
    bar.set_label("円/kWh（30円以上は同じ色）")
    _save(figure, path)


def plot_seasons(medians: pl.DataFrame, years: str, path: Path) -> None:
    figure = _figure(
        "季節ごとの1日の価格の形",
        f"30分コマごとの中央値。{years}の全日",
        SOURCE_NOTE,
    )
    axes = _axes(figure)
    for key, label, color in (
        ("spring", "春 3–5月", BLUE),
        ("summer", "夏 6–9月", ORANGE),
        ("autumn", "秋 10–11月", GREEN),
        ("winter", "冬 12–2月", YELLOW),
    ):
        season = medians.filter(pl.col("season") == key).sort("time_code")
        if season.height:
            hours = [(code - 1) / 2 for code in season["time_code"]]
            axes.plot(
                hours, season["price"].to_list(), color=color, lw=2.2, label=label
            )
    axes.set_xlim(0, 24)
    axes.set_ylim(bottom=0)
    axes.set_xticks(range(0, 25, 3))
    axes.grid(axis="y")
    axes.set_xlabel("受渡時刻（時）")
    axes.set_ylabel("円/kWh（中央値）")
    _legend(axes)
    _save(figure, path)


def plot_daily_range(monthly: pl.DataFrame, path: Path) -> None:
    months = monthly["month"].to_list()
    ranges = monthly["range"].to_list()
    figure = _figure(
        "1日の中の値差の推移",
        "各日の（最高値 − 最安値）の月間中央値",
        SOURCE_NOTE,
    )
    axes = _axes(figure)
    axes.plot(months, ranges, color=BLUE, lw=1.8)
    peak = int(np.argmax(ranges))
    for index in (peak, len(ranges) - 1):
        label = f"{months[index]:%Y-%m} {ranges[index]:.0f}円"
        axes.plot([months[index]], [ranges[index]], "o", color=BLUE, ms=6)
        axes.annotate(
            label,
            (months[index], ranges[index]),
            xytext=(-8, 8),
            textcoords="offset points",
            ha="right",
        )
    axes.set_ylim(0, max(ranges) * 1.15)
    axes.grid(axis="y")
    axes.set_ylabel("円/kWh")
    _save(figure, path)


def _border_heatmap(
    rates: pl.DataFrame,
    key: str,
    columns: Sequence[int],
    figure: Figure,
) -> tuple[Axes, np.ndarray]:
    names = [f"{first}-{second}" for first, second in BORDERS]
    grid = np.full((len(names), len(columns)), np.nan)
    for row in rates.iter_rows(named=True):
        if row[key] in columns:
            grid[names.index(row["border"]), columns.index(row[key])] = (
                row["rate"] * 100
            )
    axes = _axes(figure, 0.15, 0.72)
    image = axes.imshow(grid, aspect="auto", cmap=BLUES, vmin=0, vmax=100)
    labels = ["－".join(AREA_NAMES[area] for area in pair) for pair in BORDERS]
    axes.set_yticks(range(len(names)), labels)
    axes.tick_params(length=0)
    bar = figure.colorbar(image, cax=figure.add_axes((0.9, 0.14, 0.022, 0.65)))
    bar.set_label("分断したコマの割合（%）")
    return axes, grid


def plot_split_by_year(rates: pl.DataFrame, path: Path) -> None:
    years = rates["fy"].unique().sort().to_list()
    figure = _figure(
        "隣り合うエリアの分断率（年度別）",
        f"数字は%。上ほど北。FY{years[0]}〜FY{years[-1]}",
        SOURCE_NOTE + "2エリアの価格が異なるコマを分断と数えた。",
    )
    axes, grid = _border_heatmap(rates, "fy", years, figure)
    axes.set_xticks(range(0, len(years), 2), [str(y) for y in years[::2]])
    for (row, column), value in np.ndenumerate(grid):
        if not np.isnan(value):
            color = "#ffffff" if value >= 45 else INK
            axes.text(
                column,
                row,
                f"{value:.0f}",
                ha="center",
                va="center",
                fontsize=7.5,
                color=color,
            )
    _save(figure, path)


def plot_split_by_slot(rates: pl.DataFrame, years: str, path: Path) -> None:
    figure = _figure(
        "隣り合うエリアの分断率（時刻別）",
        f"30分コマごとの分断率。{years}",
        SOURCE_NOTE + "2エリアの価格が異なるコマを分断と数えた。",
    )
    axes, _ = _border_heatmap(rates, "time_code", list(range(1, 49)), figure)
    hours = range(0, 25, 3)
    axes.set_xticks([h * 2 - 0.5 for h in hours], [str(h) for h in hours])
    axes.set_xlabel("受渡時刻（時）")
    _save(figure, path)


def plot_area_premium(premium: pl.DataFrame, years: str, path: Path) -> None:
    values = premium["premium"].to_list()
    figure = _figure(
        "エリアプライスとシステムプライスの差",
        f"差の平均。{years}（年度ごとの平均の単純平均）",
        SOURCE_NOTE + "赤はシステムプライスより高い、青は安い。",
    )
    axes = _axes(figure, 0.13, 0.83)
    names = [AREA_NAMES[area] for area in premium["area_name"]]
    axes.barh(
        names, values, height=0.62, color=[BLUE if v < 0 else RED for v in values]
    )
    for index, value in enumerate(values):
        axes.annotate(
            f"{value:+.2f}",
            (value, index),
            xytext=(4 if value >= 0 else -4, 0),
            textcoords="offset points",
            va="center",
            ha="left" if value >= 0 else "right",
        )
    reach = max(max(map(abs, values)), 0.1) * 1.3
    axes.set_xlim(-reach, reach)
    axes.axvline(0, color="#999999", lw=1)
    axes.set_xlabel("エリアプライス − システムプライス（円/kWh）")
    axes.tick_params(axis="y", length=0)
    _save(figure, path)


def plot_horizon_error(errors: pl.DataFrame, period: str, path: Path) -> None:
    figure = _figure(
        "何日先を予測するかと誤差",
        f"システムプライス30分コマ。テスト期間 {period}",
        SOURCE_NOTE + FORECAST_NOTE,
    )
    axes = _axes(figure)
    for name, label, color in METHOD_STYLES:
        values = errors[f"mae_{name}"].to_list()
        axes.plot(errors["h"], values, color=color, lw=2.2, marker="o", label=label)
        if name == "model":
            for horizon, value in zip(errors["h"], values, strict=True):
                axes.annotate(
                    f"{value:.2f}",
                    (horizon, value),
                    xytext=(0, -16),
                    textcoords="offset points",
                    ha="center",
                    fontsize=10,
                )
    axes.set_ylim(bottom=0)
    axes.grid()
    axes.set_xlabel("何日先を予測したか")
    axes.set_ylabel("平均絶対誤差（円/kWh、小さいほど良い）")
    _legend(axes)
    _save(figure, path)


DRIVER_NOTE = "出典: JEPX スポット市場と各社のエリア需給実績（voltlake Gold・Silver）。"
AREA_COLORS = {
    "hokkaido": BLUE,
    "tokyo": ORANGE,
    "chubu": GREEN,
    "kansai": RED,
}


def plot_net_load_quintiles(table: pl.DataFrame, period: str, path: Path) -> None:
    figure = _figure(
        "ネットロードの大きさと価格",
        f"ネットロード = 需要 − 太陽光 − 風力。エリア内の5等分ごとの、価格と"
        f"直近の水準との差の中央値。{period}",
        DRIVER_NOTE,
    )
    axes = _axes(figure)
    for area, color in AREA_COLORS.items():
        rows = table.filter(pl.col("area_name") == area).sort("quintile")
        if rows.is_empty():
            continue
        axes.plot(
            rows["quintile"],
            rows["median_vs_level"],
            color=color,
            lw=2.2,
            marker="o",
            label=AREA_NAMES[area],
        )
    axes.set_xticks(range(1, 6), ["小さい", "2", "3", "4", "大きい"])
    axes.axhline(0, color=SUB, lw=1)
    axes.grid()
    axes.set_xlabel("ネットロード（エリア内の5等分）")
    axes.set_ylabel("価格 − 直近の水準の中央値（円/kWh）")
    _legend(axes)
    _save(figure, path)


def plot_solar_floor(table: pl.DataFrame, period: str, path: Path) -> None:
    figure = _figure(
        "昼の太陽光の割合と、価格の下限張り付き",
        f"10:00〜13:59。需要に対する太陽光の割合ごとの、価格が0.01円以下の割合。{period}",
        DRIVER_NOTE,
    )
    axes = _axes(figure)
    order = ["<10%", "10%-20%", "20%-30%", "30%-40%", ">=40%"]
    for area, color in AREA_COLORS.items():
        rows = table.filter(pl.col("area_name") == area)
        rates = dict(zip(rows["solar_bin"], rows["floor_rate"], strict=True))
        points = [(i, rates[b] * 100) for i, b in enumerate(order) if b in rates]
        if points:
            xs, ys = zip(*points, strict=True)
            axes.plot(xs, ys, color=color, lw=2.2, marker="o", label=AREA_NAMES[area])
    axes.set_xticks(range(len(order)), order)
    axes.set_ylim(0, 100)
    axes.grid()
    axes.set_xlabel("太陽光 ÷ 需要")
    axes.set_ylabel("下限に張り付いた割合（％）")
    _legend(axes)
    _save(figure, path)


OUTAGE_NOTE = "出典: JEPX スポット市場、発電情報公開システム HJKS（voltlake Gold）。"


def plot_outage_season(panel: pl.DataFrame, period: str, path: Path) -> None:
    """Monthly outages above the monthly price: two panels, one time axis."""
    monthly = (
        panel.group_by("day")
        .agg(pl.col("outage_mw").sum(), pl.col("price").mean())
        .group_by(pl.col("day").dt.month_start().alias("month"))
        .agg(pl.col("outage_mw").mean() / 1000, pl.col("price").mean())
        .sort("month")
    )
    figure = _figure(
        "発電所の停止と価格の、月ごとの動き",
        f"9エリアの停止出力の合計と、エリア価格の平均。{period}（最後の月は途中まで）",
        OUTAGE_NOTE,
    )
    months = monthly["month"].to_list()
    panels = (
        ("outage_mw", "停止出力（GW）", ORANGE, 0.50),
        ("price", "価格（円/kWh）", BLUE, 0.12),
    )
    for column, label, color, bottom in panels:
        axes = figure.add_axes((0.09, bottom, 0.87, 0.31))
        axes.plot(months, monthly[column].to_list(), color=color, lw=2.2, marker="o")
        axes.set_ylim(bottom=0)
        axes.set_ylabel(label)
        axes.grid()
        if column == "outage_mw":
            axes.tick_params(labelbottom=False)
    _save(figure, path)


def plot_outage_event(response: pl.DataFrame, period: str, path: Path) -> None:
    """The price around a jump in unplanned outages, with its 95% interval."""
    offsets = response["offset"].to_list()
    figure = _figure(
        "計画外停止が急に増えた日の前後の価格",
        f"前の週の同じ曜日との差から、ふだんの差を引いた平均。帯は95%区間。{period}",
        OUTAGE_NOTE + "0日目 = 計画外停止が前日より500MW以上増えた日。",
    )
    axes = _axes(figure)
    axes.fill_between(
        offsets,
        response["low"].to_list(),
        response["high"].to_list(),
        color=BLUE,
        alpha=0.15,
        lw=0,
    )
    axes.plot(offsets, response["effect"].to_list(), color=BLUE, lw=2.2, marker="o")
    axes.axhline(0, color=SUB, lw=1)
    axes.axvline(0, color=SUB, lw=1)
    axes.grid(axis="y")
    axes.set_xticks(offsets, [f"{offset:+d}" if offset else "0" for offset in offsets])
    axes.set_xlabel("停止が増えた日からの日数")
    axes.set_ylabel("価格の差（円/kWh）")
    _save(figure, path)


def plot_week(week: pl.DataFrame, origin: date, path: Path) -> None:
    """``week``: one row per day and slot, each day forecast from ``origin``."""
    ordered = week.sort("day", "slot")
    days = ordered["day"].unique(maintain_order=True).to_list()
    x = [index / 48 for index in range(ordered.height)]
    model_error = (ordered["model"] - ordered["actual"]).abs().mean()
    figure = _figure(
        "直近の1週間の予測と実際",
        f"{origin} 受渡分までの価格で、その後の {len(days)} 日を予測。"
        f"この期間のモデルの誤差 {model_error:.2f} 円/kWh",
        SOURCE_NOTE + "データの最後の1週間を機械的に選んだ例。",
    )
    axes = _axes(figure)
    for column, label, color in (
        ("actual", "実際の価格", INK),
        ("avg4w", "直近4週の平均", ORANGE),
        ("model", "機械学習モデル", BLUE),
    ):
        axes.plot(x, ordered[column].to_list(), color=color, lw=1.9, label=label)
    axes.set_xticks(
        [index + 0.5 for index in range(len(days))],
        [f"{d.month}/{d.day}（{WEEKDAYS[d.weekday()]}）" for d in days],
    )
    for index in range(1, len(days)):
        axes.axvline(index, color="#cccccc", lw=0.8)
    axes.set_xlim(0, len(days))
    axes.set_ylim(bottom=0)
    axes.set_ylabel("円/kWh")
    _legend(axes)
    _save(figure, path)


BAND_NOTE = (
    "出典: JEPX スポット市場（voltlake Gold）、天気は Open-Meteo.com（CC BY 4.0）。"
)
BAND_STYLES = (
    ("simple", "直近28日の分位", ORANGE),
    ("model", "学習した幅", BLUE),
    ("adjusted", "直近の外れ方で直した幅", GREEN),
)


FORECAST_DOTS = (
    ("best_simple", "一番良い単純な方法", ORANGE),
    ("system_plus_gap", "システムの予測 + いつもの差", GREEN),
    ("scaled_weather", "エリアごとに学習", BLUE),
)
ABOVE_PANEL_TITLE = 1.07


def _two_years(
    figure: Figure, years: Sequence[int], left: float
) -> list[tuple[int, Axes]]:
    """One panel per fiscal year, side by side."""
    width = (0.96 - left - 0.05) / 2
    panels = []
    for position, year in enumerate(years):
        axes = _axes(figure, left + position * (width + 0.05), width, height=0.6)
        axes.set_title(f"{year}年度", loc="left", fontsize=12, color=SUB)
        panels.append((year, axes))
    return panels


def _dots_by_area(
    figure: Figure,
    table: pl.DataFrame,
    columns: Sequence[tuple[str, str, str]],
    limit: float,
) -> None:
    """One panel per year, a row per area, a dot per (column, label, color)."""
    years = sorted(table["fy"].unique())
    rows = list(reversed(list(AREA_NAMES)))
    for year, axes in _two_years(figure, years, 0.09):
        part = table.filter(pl.col("fy") == year)
        by_area = {row["series"]: row for row in part.iter_rows(named=True)}
        for column, label, color in columns:
            values = [by_area[area][column] for area in rows]
            axes.scatter(values, range(len(rows)), s=70, color=color, label=label)
        axes.set_yticks(range(len(rows)), [AREA_NAMES[area] for area in rows])
        axes.set_xlim(0, limit)
        axes.grid()
        if year == years[0]:
            _legend(axes, ABOVE_PANEL_TITLE)
        else:
            axes.set_yticklabels([])


def plot_area_errors(
    errors: pl.DataFrame, simple: Sequence[str], period: str, path: Path
) -> None:
    """Per area, the forecast against the best simple method and system + gap."""
    figure = _figure(
        "エリア価格の1日先の誤差",
        f"30分コマの平均絶対誤差（円/kWh、小さいほど良い）。{period}",
        BAND_NOTE,
    )
    table = errors.with_columns(pl.min_horizontal(simple).alias("best_simple"))
    shown = table.select("best_simple", "system_plus_gap", "scaled_weather")
    limit = float(shown.to_numpy().max()) * 1.05
    _dots_by_area(figure, table, FORECAST_DOTS, limit)
    _save(figure, path)


def plot_band_coverage(table: pl.DataFrame, period: str, path: Path) -> None:
    """Per days ahead, the share of slots inside each band, against 80%."""
    figure = _figure(
        "実際の価格が、予測の幅に入った割合",
        f"システムプライス30分コマ、P10〜P90（目標は80%）。{period}",
        BAND_NOTE,
    )
    years = sorted(table["fy"].unique())
    for year, axes in _two_years(figure, years, 0.09):
        axes.axhline(80, color=INK, lw=1, ls=(0, (4, 3)))
        for name, label, color in BAND_STYLES:
            part = table.filter((pl.col("fy") == year) & (pl.col("band") == name))
            axes.plot(
                part["h"],
                (part["coverage"] * 100).to_list(),
                color=color,
                lw=2.2,
                marker="o",
                label=label,
            )
        axes.set_ylim(0, 100)
        axes.set_xlabel("何日先を予測したか")
        axes.grid()
        if year == years[0]:
            axes.set_ylabel("幅に入ったコマの割合（%）")
            _legend(axes, ABOVE_PANEL_TITLE)
    _save(figure, path)


def plot_band_days(
    rows: pl.DataFrame, bands: Mapping[str, tuple[str, str]], path: Path
) -> None:
    """The last days, each forecast one day ahead: the price and two bands."""
    ordered = rows.sort("day", "slot")
    days = ordered["day"].unique(maintain_order=True).to_list()
    x = [index / 48 for index in range(ordered.height)]
    figure = _figure(
        "1日先の予測の幅と、実際の価格",
        f"システムプライス。毎日1日先を予測した、最後の{len(days)}日",
        BAND_NOTE + "最後の期間を機械的に選んだ例。",
    )
    axes = _axes(figure)
    for (name, label, color), alpha in zip(BAND_STYLES[1:], (0.28, 0.18), strict=True):
        low, high = (ordered[column].to_list() for column in bands[name])
        axes.fill_between(x, low, high, color=color, alpha=alpha, lw=0, label=label)
    axes.plot(x, ordered["actual"].to_list(), color=INK, lw=1.6, label="実際の価格")
    axes.set_xticks(
        [index + 0.5 for index in range(len(days))],
        [f"{day.month}/{day.day}" for day in days],
    )
    axes.set_xlim(0, len(days))
    axes.set_ylim(bottom=0)
    axes.set_ylabel("円/kWh")
    axes.grid(axis="y")
    _legend(axes)
    _save(figure, path)


BATTERY_NOTE = (
    "1日1回、1MWhを買って85%を売る。スポット市場の値差だけで、設備などの費用は引いていない。\n"
    + BAND_NOTE
)


def plot_battery_ceiling(table: pl.DataFrame, path: Path) -> None:
    """Area by fiscal year: the most a battery could have earned per day."""
    years = sorted(table["fy"].unique())
    grid = np.full((len(AREA_NAMES), len(years)), np.nan)
    for row in table.iter_rows(named=True):
        grid[list(AREA_NAMES).index(row["series"]), years.index(row["fy"])] = (
            row["ceiling"] / 1000
        )
    figure = _figure(
        "蓄電池がスポット市場で稼げた上限",
        f"1日あたり、千円。翌日の価格が全部分かっていた場合。2時間で充電し、2時間で放電。"
        f"{years[-1]}年度は途中まで",
        "1日1回、1MWhを買って85%を売る。設備などの費用は引いていない。" + SOURCE_NOTE,
    )
    axes = _axes(figure, 0.09, 0.78)
    image = axes.imshow(grid, aspect="auto", cmap=BLUES, vmin=0)
    middle = float(np.nanmax(grid)) * 0.45
    for (row, column), value in np.ndenumerate(grid):
        if not np.isnan(value):
            color = "#ffffff" if value >= middle else INK
            axes.text(
                column, row, f"{value:.1f}", ha="center", va="center", color=color
            )
    axes.set_yticks(range(len(AREA_NAMES)), list(AREA_NAMES.values()))
    axes.set_xticks(range(len(years)), [str(year) for year in years])
    axes.set_xlabel("年度")
    axes.tick_params(length=0)
    bar = figure.colorbar(image, cax=figure.add_axes((0.9, 0.14, 0.022, 0.65)))
    bar.set_label("千円/日")
    _save(figure, path)


def plot_battery_share(
    shares: pl.DataFrame, rivals: Sequence[str], period: str, path: Path
) -> None:
    """Per area, how much of the ceiling the forecast and its rivals earned."""
    figure = _figure(
        "蓄電池の収入は、上限の何%か",
        f"翌日の価格を予測して動かし、実際の価格で精算（大きいほど良い）。{period}",
        BATTERY_NOTE,
    )
    percent = shares.with_columns(pl.exclude("series", "fy") * 100).with_columns(
        pl.max_horizontal(rivals).alias("best_rival")
    )
    dots = (
        ("persistence", "前日と同じ時間に動かす", YELLOW),
        ("best_rival", "比べた方法の一番良いもの", ORANGE),
        ("scaled_weather", "段階6の予測", BLUE),
    )
    _dots_by_area(figure, percent, dots, 100)
    _save(figure, path)


def plot_battery_day(
    title: str,
    actual: np.ndarray,
    expected: np.ndarray,
    best: np.ndarray,
    planned: np.ndarray,
    path: Path,
) -> None:
    """One day: both prices, and when the battery bought and sold."""
    figure = _figure(
        "予測で決めた動かし方と、一番良かった動かし方",
        f"{title}。評価した最後の日を機械的に選んだ例",
        BATTERY_NOTE,
    )
    axes = figure.add_axes((0.09, 0.36, 0.87, 0.43))
    edges = [slot / 2 for slot in range(49)]
    for prices, label, color in (
        (actual, "実際の価格", INK),
        (expected, "前日までに出した予測", BLUE),
    ):
        axes.stairs(prices, edges, baseline=None, color=color, lw=2, label=label)
    axes.set_ylim(bottom=0)
    axes.set_ylabel("円/kWh")
    _legend(axes)
    lanes = figure.add_axes((0.09, 0.16, 0.87, 0.14), sharex=axes)
    for lane, actions in enumerate((planned, best)):
        for action, label, color in ((1, "充電", GREEN), (-1, "放電", ORANGE)):
            starts = np.flatnonzero(actions == action) / 2
            lanes.barh(
                [lane] * len(starts),
                0.5,
                left=starts,
                height=0.6,
                color=color,
                label=label if lane == 0 else None,
            )
    lanes.set_yticks([0, 1], ["予測", "上限"])
    lanes.set_ylim(-0.6, 1.6)
    lanes.set_xlim(0, 24)
    lanes.set_xticks(range(0, 25, 3), [f"{hour}時" for hour in range(0, 25, 3)])
    lanes.legend(
        frameon=False, loc="lower right", bbox_to_anchor=(1, 0.95), ncol=2, fontsize=11
    )
    for panel in (axes, lanes):
        panel.grid(axis="x")
    axes.tick_params(labelbottom=False)
    _save(figure, path)
