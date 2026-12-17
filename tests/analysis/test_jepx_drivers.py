"""Stage 3 of the JEPX analysis (docs/design/jepx-price-drivers.md)."""

from __future__ import annotations

from datetime import date, timedelta

import polars as pl
import pytest

from analysis.jepx.drivers import (
    driver_correlations,
    explain_price,
    join_drivers,
    midday_floor_by_solar_share,
    net_load_quintiles,
    with_levels,
)


def _supply(area: str, first: date, days: int, **overrides: float) -> pl.DataFrame:
    rows = []
    for offset in range(days):
        day = first + timedelta(days=offset)
        for slot in range(48):
            row = {
                "area_name": area,
                "target_date": day,
                "slot_of_day": slot,
                "demand_mw": 1000 + slot * 10 + offset,
                "solar_mw": 0 if slot < 20 or slot > 33 else 300,
                "wind_mw": 50,
            }
            rows.append({**row, **overrides})
    return pl.DataFrame(rows).with_columns(pl.col(pl.Int64).cast(pl.Int64))


def _prices(supply: pl.DataFrame, price: pl.Expr) -> pl.DataFrame:
    return supply.select(
        pl.col("area_name"),
        pl.col("target_date").alias("delivery_date"),
        (pl.col("slot_of_day") + 1).cast(pl.Int32).alias("time_code"),
        price.cast(pl.Float64).alias("area_price"),
    )


def test_join_matches_slot_to_time_code_and_reports_unmatched() -> None:
    supply = _supply("tokyo", date(2025, 1, 1), 2)
    prices = _prices(supply, pl.lit(10.0)).filter(pl.col("time_code") != 5)

    joined, unmatched = join_drivers(prices, supply)

    assert joined.height == 96 - 2
    assert unmatched == 2
    assert {"net_load", "solar_share", "at_floor"} <= set(joined.columns)


def test_net_load_is_demand_minus_solar_and_wind_and_null_rows_are_dropped() -> None:
    supply = _supply("tokyo", date(2025, 1, 1), 1).with_columns(
        pl.when(pl.col("slot_of_day") == 0)
        .then(None)
        .otherwise(pl.col("solar_mw"))
        .alias("solar_mw")
    )
    prices = _prices(supply, pl.lit(10.0))

    joined, _ = join_drivers(prices, supply)

    noon = joined.filter(pl.col("slot") == 24).row(0, named=True)
    assert noon["net_load"] == noon["demand_mw"] - 300 - 50
    assert noon["solar_share"] == pytest.approx(300 / noon["demand_mw"])
    assert joined.filter(pl.col("slot") == 0).is_empty()


def test_at_floor_means_price_at_or_below_one_sen() -> None:
    supply = _supply("tokyo", date(2025, 1, 1), 1)
    prices = _prices(
        supply, pl.when(pl.col("slot_of_day") < 10).then(0.01).otherwise(5.0)
    )

    joined, _ = join_drivers(prices, supply)

    assert joined.filter(pl.col("at_floor"))["slot"].max() == 9


def test_quintiles_are_cut_within_each_area() -> None:
    low = _supply("tokyo", date(2025, 1, 1), 60)
    high = _supply("kansai", date(2025, 1, 1), 60).with_columns(
        pl.col("demand_mw") * 10
    )
    supply = pl.concat([low, high])
    net = pl.col("demand_mw") - pl.col("solar_mw") - pl.col("wind_mw")
    prices = _prices(supply, net / 100)
    joined, _ = join_drivers(prices, supply)

    table = net_load_quintiles(with_levels(joined))

    for area in ("tokyo", "kansai"):
        rows = table.filter(pl.col("area_name") == area).sort("quintile")
        assert rows["quintile"].to_list() == [1, 2, 3, 4, 5]
        assert rows["n"].sum() == 26 * 48
        assert rows["median"].is_sorted()


def test_midday_floor_rate_counts_only_ten_to_two() -> None:
    supply = _supply("tokyo", date(2025, 1, 1), 3)
    prices = _prices(supply, pl.when(pl.col("solar_mw") > 0).then(0.01).otherwise(8.0))
    joined, _ = join_drivers(prices, supply)

    table = midday_floor_by_solar_share(joined)

    assert table["n"].sum() == 3 * 8
    assert table["floor_rate"].to_list() == [1.0]


def test_correlations_have_one_row_per_area() -> None:
    supply = pl.concat([_supply(a, date(2025, 1, 1), 4) for a in ("tokyo", "chubu")])
    prices = _prices(supply, pl.col("demand_mw") / 100)
    joined, _ = join_drivers(prices, supply)

    table = driver_correlations(joined)

    assert sorted(table["area_name"].to_list()) == ["chubu", "tokyo"]
    assert all(value > 0.99 for value in table["demand_mw"].to_list())


def test_level_uses_only_prices_a_week_or_more_before_the_day() -> None:
    supply = _supply("tokyo", date(2025, 1, 1), 60)
    joined, _ = join_drivers(_prices(supply, pl.col("demand_mw") / 100), supply)
    cutoff = date(2025, 2, 20)
    altered = joined.with_columns(
        pl.when(pl.col("day") >= cutoff)
        .then(pl.col("price") + 50.0)
        .otherwise(pl.col("price"))
        .alias("price")
    )

    before = with_levels(joined).group_by("day").agg(pl.col("level").first())
    after = with_levels(altered).group_by("day").agg(pl.col("level").first())
    both = before.join(after, on="day", suffix="_after")
    unchanged = both.filter(pl.col("level") == pl.col("level_after"))["day"]

    # A day's level may differ only from the 7th day after the first moved price.
    assert unchanged.max() == cutoff + timedelta(days=6)


def test_explain_price_scores_every_model_on_the_days_from_the_split() -> None:
    supply = _supply("tokyo", date(2025, 1, 1), 100)
    joined, _ = join_drivers(_prices(supply, pl.col("demand_mw") / 100), supply)

    table = explain_price(with_levels(joined), date(2025, 2, 15))

    assert table["model"].to_list() == [
        "level_only",
        "slot_weekday",
        "plus_demand",
        "plus_solar_wind",
    ]
    # 100 days from Jan 1 end on Apr 10; Feb 15 to Apr 10 is 55 days.
    assert table["n_test"].unique().to_list() == [55 * 48]
    # The price follows demand, so the models that see it beat the level alone.
    by_model = dict(zip(table["model"], table["mae"], strict=True))
    assert by_model["plus_demand"] < by_model["level_only"]
