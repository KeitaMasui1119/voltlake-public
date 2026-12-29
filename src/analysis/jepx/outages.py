"""Stage 5: do outages move the area price (docs/design/jepx-outage-effect.md).

Outages come from ``gold.hjks_outage_daily``, which holds the latest version of
each outage. A period may have been published after the day it covers, so these
tables explain the price; they do not show what a forecast could have used.
"""

from __future__ import annotations

from datetime import date, timedelta

import numpy as np
import polars as pl
from sklearn.ensemble import HistGradientBoostingRegressor

from analysis.jepx.drivers import model_features
from analysis.jepx.forecast import MODEL_PARAMS
from analysis.jepx.weather import VARIABLES

AREAS = (
    "hokkaido",
    "tohoku",
    "tokyo",
    "chubu",
    "hokuriku",
    "kansai",
    "chugoku",
    "shikoku",
    "kyushu",
)
WEEK = 7
EVENT_RISE_MW = 500.0
EVENT_DAYS = range(-3, 7)
BOOTSTRAP_DRAWS = 2000
WEATHER = tuple(f"obs_{name}" for name in VARIABLES)
# Each step adds to the one before; the gain is over the weather alone.
MODELS = (
    ("weather", WEATHER),
    ("plus_area", (*WEATHER, "area_outage_mw")),
    ("plus_all", (*WEATHER, "area_outage_mw", "all_outage_mw")),
)
OUTAGE_COLUMNS = ("outage_mw", "unplanned_outage_mw")


def daily_outages(
    outages: pl.DataFrame, first: date, last: date, areas: tuple[str, ...] = AREAS
) -> pl.DataFrame:
    """One row per area and day, over all fuels; no row in gold is zero."""
    grid = pl.DataFrame({"area_name": areas}).join(
        pl.DataFrame({"day": pl.date_range(first, last, eager=True)}), how="cross"
    )
    totals = outages.group_by("area_name", pl.col("target_date").alias("day")).agg(
        pl.col(OUTAGE_COLUMNS).sum()
    )
    return (
        grid.join(totals, on=["area_name", "day"], how="left")
        .with_columns(pl.col(OUTAGE_COLUMNS).fill_null(0.0))
        .sort("area_name", "day")
    )


def add_outages(rows: pl.DataFrame, daily: pl.DataFrame) -> pl.DataFrame:
    """Add the area's outage and the total of every area to ``rows``."""
    everywhere = daily.group_by("day").agg(
        pl.col("outage_mw").sum().alias("all_outage_mw")
    )
    own = daily.select("area_name", "day", pl.col("outage_mw").alias("area_outage_mw"))
    return rows.join(own, on=["area_name", "day"], how="inner").join(
        everywhere, on="day", how="inner"
    )


def daily_panel(prices: pl.DataFrame, daily: pl.DataFrame) -> pl.DataFrame:
    """The day's mean area price beside its outages, one row per area and day."""
    means = prices.group_by("area_name", pl.col("delivery_date").alias("day")).agg(
        pl.col("area_price").mean().alias("price")
    )
    return daily.join(means, on=["area_name", "day"], how="inner").sort(
        "area_name", "day"
    )


def outage_correlations(panel: pl.DataFrame) -> pl.DataFrame:
    """Correlation of price and outage, raw and within the calendar month.

    Maintenance is planned for the cheap seasons, so the raw figure mostly shows
    the season; subtracting the month's mean takes it out.
    """
    columns = {"outage": "outage_mw", "unplanned": "unplanned_outage_mw"}
    month = pl.col("day").dt.truncate("1mo")
    within = panel.with_columns(
        (pl.col(name) - pl.col(name).mean().over("area_name", month)).alias(
            f"{name}_within"
        )
        for name in ("price", *columns.values())
    )
    raw = [
        pl.corr("price", column).alias(f"{label}_raw")
        for label, column in columns.items()
    ]
    inside = [
        pl.corr("price_within", f"{column}_within").alias(f"{label}_within_month")
        for label, column in columns.items()
    ]
    return (
        within.group_by("area_name")
        .agg(*raw, *inside, pl.len().alias("days"))
        .sort("area_name")
    )


def find_events(daily: pl.DataFrame, rise_mw: float = EVENT_RISE_MW) -> pl.DataFrame:
    """Days whose unplanned outage is ``rise_mw`` or more above the day before."""
    rise = pl.col("unplanned_outage_mw").diff().over("area_name", order_by="day")
    return (
        daily.with_columns(rise.alias("rise_mw"))
        .filter(pl.col("rise_mw") >= rise_mw)
        .select("area_name", "day", "rise_mw")
        .sort("area_name", "day")
    )


def quiet_days(daily: pl.DataFrame, events: pl.DataFrame) -> pl.DataFrame:
    """The area's days more than a week from every event of that area."""
    near = (
        events.select("area_name", "day")
        .join(pl.DataFrame({"offset": list(range(-WEEK, WEEK + 1))}), how="cross")
        .select("area_name", pl.col("day") + pl.duration(days=pl.col("offset")))
    )
    return daily.select("area_name", "day").join(
        near, on=["area_name", "day"], how="anti"
    )


def week_ago_changes(panel: pl.DataFrame) -> pl.DataFrame:
    """The daily price minus that of the same weekday a week earlier."""
    earlier = panel.select(
        "area_name",
        pl.col("day") + timedelta(days=WEEK),
        pl.col("price").alias("week_ago"),
    )
    change = (pl.col("price") - pl.col("week_ago")).alias("change")
    return (
        panel.join(earlier, on=["area_name", "day"], how="inner")
        .select("area_name", "day", change)
        .sort("area_name", "day")
    )


def _week_interval(rows: pl.DataFrame, value: str) -> tuple[float, float]:
    """95% interval of the mean of ``value`` when whole weeks are drawn again.

    Areas share a day's price and nearby days are alike, so the week is the unit.
    """
    blocks = (
        rows.group_by(pl.col("day").dt.truncate("1w").alias("week"))
        .agg(pl.col(value).sum().alias("total"), pl.len().alias("n"))
        .sort("week")
    )
    total, count = blocks["total"].to_numpy(), blocks["n"].to_numpy()
    picks = np.random.default_rng(0).integers(
        0, len(total), (BOOTSTRAP_DRAWS, len(total))
    )
    means = total[picks].sum(axis=1) / count[picks].sum(axis=1)
    low, high = np.quantile(means, [0.025, 0.975])
    return float(low), float(high)


type WeeklySums = tuple[np.ndarray, np.ndarray]


def _weekly_changes(
    rows: pl.DataFrame, weeks: list[date], areas: list[str]
) -> WeeklySums:
    """The sum and the count of ``change``, each shaped (weeks, areas)."""
    totals = np.zeros((len(weeks), len(areas)))
    counts = np.zeros_like(totals)
    week = pl.col("day").dt.truncate("1w").alias("week")
    sums = rows.group_by(week, "area_name").agg(
        pl.col("change").sum().alias("total"), pl.len().alias("n")
    )
    for row in sums.iter_rows(named=True):
        cell = weeks.index(row["week"]), areas.index(row["area_name"])
        totals[cell], counts[cell] = row["total"], row["n"]
    return totals, counts


def _effects(picks: np.ndarray, events: WeeklySums, usual: WeeklySums) -> np.ndarray:
    """The mean change over the usual one, for each row of ``picks``.

    A row says how often each week is taken. It gives NaN when it takes no
    event, or no quiet day of an area whose events it takes.
    """
    total, count = picks @ events[0], picks @ events[1]
    with np.errstate(invalid="ignore", divide="ignore"):
        usual_change = (picks @ usual[0]) / (picks @ usual[1])
        excess = total - np.where(count > 0, count * usual_change, 0.0)
        return excess.sum(axis=1) / count.sum(axis=1)


def event_response(
    changes: pl.DataFrame, events: pl.DataFrame, quiet: pl.DataFrame
) -> pl.DataFrame:
    """The week-ago change around the events, over that of the area's quiet days.

    The 95% interval draws whole weeks again, and with them both the events and
    the quiet days, so it holds the spread of the comparison as well.
    """
    quiet_changes = changes.join(quiet, on=["area_name", "day"], how="semi")
    areas = quiet_changes["area_name"].unique().sort().to_list()
    weeks = changes["day"].dt.truncate("1w").unique().sort().to_list()
    usual = _weekly_changes(quiet_changes, weeks, areas)
    draws = np.random.default_rng(0).multinomial(
        len(weeks), np.full(len(weeks), 1 / len(weeks)), BOOTSTRAP_DRAWS
    )
    once = np.ones((1, len(weeks)))
    rows = []
    for offset in EVENT_DAYS:
        priced = (
            events.filter(pl.col("area_name").is_in(areas))
            .select("area_name", pl.col("day") + timedelta(days=offset))
            .join(changes, on=["area_name", "day"], how="inner")
        )
        sums = _weekly_changes(priced, weeks, areas)
        low, high = np.nanquantile(_effects(draws, sums, usual), [0.025, 0.975])
        rows.append(
            {
                "offset": offset,
                "effect": float(_effects(once, sums, usual)[0]),
                "low": float(low),
                "high": float(high),
                "n": priced.height,
            }
        )
    return pl.DataFrame(rows)


def score_outages(rows: pl.DataFrame, split: date) -> pl.DataFrame:
    """Mean absolute error per area and model, and the gain over the weather.

    ``rows`` carry ``vs_level``, observed weather and the outages. They are cut
    by date at ``split``, never mixed.
    """
    reference = MODELS[0][0]
    scores = []
    for area in rows["area_name"].unique().sort():
        part = rows.filter(pl.col("area_name") == area)
        train = part.filter(pl.col("day") < split)
        test = part.filter(pl.col("day") >= split)
        errors: dict[str, np.ndarray] = {}
        for name, extra in MODELS:
            model = HistGradientBoostingRegressor(**MODEL_PARAMS)
            model.fit(model_features(train, extra), train["vs_level"].to_numpy())
            predicted = model.predict(model_features(test, extra))
            errors[name] = np.abs(predicted - test["vs_level"].to_numpy())
        for name, error in errors.items():
            row = {"area_name": area, "model": name, "mae": float(error.mean())}
            if name == reference:
                scores.append({**row, "gain": None, "low": None, "high": None})
                continue
            gain = errors[reference] - error
            low, high = _week_interval(
                test.select("day", pl.Series("gain", gain)), "gain"
            )
            scores.append({**row, "gain": float(gain.mean()), "low": low, "high": high})
    return pl.DataFrame(scores, infer_schema_length=None)
