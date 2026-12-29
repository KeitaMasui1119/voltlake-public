"""Unit tests for the power system page's gold-layer reads.

Relations are local frames, as in ``test_queries.py``; every expected number
here is worked out by hand from the rows above it.
"""

from __future__ import annotations

from collections.abc import Iterator
from datetime import date

import duckdb
import polars as pl
import pytest

from common.duckdb_utils import create_duckdb_connection
from dashboard.power_queries import (
    SOURCES,
    fetch_fiscal_years,
    fetch_forecast_errors,
    fetch_market_areas,
    fetch_market_days,
    fetch_outage_days,
    fetch_source_shares,
)

RELATION = "gold_table"


@pytest.fixture
def conn() -> Iterator[duckdb.DuckDBPyConnection]:
    connection = create_duckdb_connection(configure_s3=False)
    yield connection
    connection.close()


def _market_row(day: date, area: str = "tokyo", **overrides: object) -> dict:
    return {
        "target_date": day,
        "area_name": area,
        "avg_price": 12.5,
        "demand_mwh": 800_000.0,
        "renewable_to_demand_ratio": 0.25,
        "outage_mw": 20_000.0,
        **overrides,
    }


def _outage_row(day: date, fuel: str, area: str = "tokyo", **overrides: object) -> dict:
    return {
        "target_date": day,
        "area_name": area,
        "fuel_type": fuel,
        "outage_mw": 0.0,
        "planned_outage_mw": 0.0,
        "unplanned_outage_mw": 0.0,
        "output_reduction_mw": 0.0,
        "unit_count": 1,
        **overrides,
    }


def _supply_row(day: date, area: str = "tokyo", **overrides: object) -> dict:
    return {
        "target_date": day,
        "area_name": area,
        "demand_mwh": 1_000.0,
        **dict.fromkeys(SOURCES, 0.0),
        **overrides,
    }


SUPPLY_SCHEMA = {
    "target_date": pl.Date,
    "area_name": pl.String,
    "demand_mwh": pl.Float64,
    **dict.fromkeys(SOURCES, pl.Float64),
}


def test_market_areas_are_listed_once_in_a_stable_order(
    conn: duckdb.DuckDBPyConnection,
) -> None:
    rows = [
        _market_row(date(2026, 4, day), area)
        for day in (1, 2)
        for area in ("tokyo", "chubu")
    ]
    conn.register(RELATION, pl.DataFrame(rows))

    assert fetch_market_areas(conn, market_relation=RELATION) == ["chubu", "tokyo"]


def test_the_page_opens_on_the_latest_fiscal_year_with_a_price(
    conn: duckdb.DuckDBPyConnection,
) -> None:
    """Outages are published a year ahead, so the newest year has no price."""
    # Arrange
    conn.register("market", pl.DataFrame([_market_row(date(2027, 3, 31))]))
    conn.register(
        "outage",
        pl.DataFrame(
            [_outage_row(day, "lng") for day in (date(2026, 4, 1), date(2027, 4, 1))]
        ),
    )

    # Act
    years, latest = fetch_fiscal_years(
        conn, market_relation="market", outage_relation="outage"
    )

    # Assert
    assert years == [2027, 2026]
    assert latest == 2026


def test_a_priced_year_without_an_outage_is_still_a_choice(
    conn: duckdb.DuckDBPyConnection,
) -> None:
    conn.register("market", pl.DataFrame([_market_row(date(2026, 4, 1))]))
    conn.register("outage", pl.DataFrame([_outage_row(date(2025, 4, 1), "lng")]))

    years, latest = fetch_fiscal_years(
        conn, market_relation="market", outage_relation="outage"
    )

    assert years == [2026, 2025]
    assert latest == 2026


def test_market_days_keep_one_area_and_fiscal_year_in_display_units(
    conn: duckdb.DuckDBPyConnection,
) -> None:
    # Arrange
    conn.register(
        RELATION,
        pl.DataFrame(
            [
                _market_row(date(2026, 4, 2)),
                _market_row(date(2026, 4, 1)),
                _market_row(date(2026, 3, 31)),
                _market_row(date(2026, 4, 1), "chubu"),
            ]
        ),
    )

    # Act
    frame = fetch_market_days(
        conn, market_relation=RELATION, fiscal_year=2026, area_name="tokyo"
    )

    # Assert
    assert frame.rows() == [
        (date(2026, 4, 1), 12.5, 800.0, 25.0, 20_000.0),
        (date(2026, 4, 2), 12.5, 800.0, 25.0, 20_000.0),
    ]


def test_market_days_leave_an_incomplete_day_null(
    conn: duckdb.DuckDBPyConnection,
) -> None:
    conn.register(
        RELATION,
        pl.DataFrame(
            [
                _market_row(date(2026, 4, 1)),
                _market_row(
                    date(2026, 4, 2), demand_mwh=None, renewable_to_demand_ratio=None
                ),
            ]
        ),
    )

    frame = fetch_market_days(
        conn, market_relation=RELATION, fiscal_year=2026, area_name="tokyo"
    )

    assert frame["demand_gwh"].to_list() == [800.0, None]
    assert frame["renewable_pct"].to_list() == [25.0, None]


def test_outage_days_add_the_fuels_up_by_kind(
    conn: duckdb.DuckDBPyConnection,
) -> None:
    # Arrange
    day = date(2026, 4, 1)
    conn.register(
        RELATION,
        pl.DataFrame(
            [
                _outage_row(
                    day, "lng", outage_mw=700.0, planned_outage_mw=700.0, unit_count=2
                ),
                _outage_row(
                    day,
                    "coal",
                    outage_mw=350.0,
                    unplanned_outage_mw=300.0,
                    output_reduction_mw=50.0,
                    unit_count=3,
                ),
                _outage_row(day, "coal", "chubu", outage_mw=9_999.0),
            ]
        ),
    )

    # Act
    frame = fetch_outage_days(
        conn, outage_relation=RELATION, fiscal_year=2026, area_name="tokyo"
    )

    # Assert
    assert frame.rows() == [(day, 700.0, 300.0, 50.0, 1_050.0, 5)]


def test_source_shares_divide_the_months_sums_not_the_daily_ratios(
    conn: duckdb.DuckDBPyConnection,
) -> None:
    """100 of 1,000 and 900 of 3,000 are 25% of the month, not a mean of 20%."""
    # Arrange
    conn.register(
        RELATION,
        pl.DataFrame(
            [
                _supply_row(date(2026, 4, 1), demand_mwh=1_000.0, solar_mwh=100.0),
                _supply_row(date(2026, 4, 2), demand_mwh=3_000.0, solar_mwh=900.0),
            ],
            schema=SUPPLY_SCHEMA,
        ),
    )

    # Act
    frame = fetch_source_shares(
        conn, supply_relation=RELATION, fiscal_year=2026, area_name="tokyo"
    )

    # Assert
    solar = frame.filter(pl.col("source") == "solar_mwh")
    assert solar.rows() == [(date(2026, 4, 1), "solar_mwh", 1.0, 25.0, 2)]


def test_source_shares_leave_out_days_without_the_source_or_the_demand(
    conn: duckdb.DuckDBPyConnection,
) -> None:
    # Arrange: only the first day has both the solar output and the demand.
    conn.register(
        RELATION,
        pl.DataFrame(
            [
                _supply_row(date(2026, 4, 1), solar_mwh=200.0),
                _supply_row(date(2026, 4, 2), solar_mwh=None),
                _supply_row(date(2026, 4, 3), solar_mwh=500.0, demand_mwh=None),
            ],
            schema=SUPPLY_SCHEMA,
        ),
    )

    # Act
    frame = fetch_source_shares(
        conn, supply_relation=RELATION, fiscal_year=2026, area_name="tokyo"
    )

    # Assert
    solar = frame.filter(pl.col("source") == "solar_mwh")
    assert solar.select("demand_pct", "day_count").rows() == [(20.0, 1)]
    wind = frame.filter(pl.col("source") == "wind_mwh")
    assert wind.select("demand_pct", "day_count").rows() == [(0.0, 2)]


def test_source_shares_of_an_area_without_supply_data_are_empty(
    conn: duckdb.DuckDBPyConnection,
) -> None:
    conn.register(
        RELATION, pl.DataFrame([_supply_row(date(2026, 4, 1))], schema=SUPPLY_SCHEMA)
    )

    frame = fetch_source_shares(
        conn, supply_relation=RELATION, fiscal_year=2026, area_name="kyushu"
    )

    assert frame.is_empty()


def test_forecast_errors_average_the_size_and_keep_the_direction_apart(
    conn: duckdb.DuckDBPyConnection,
) -> None:
    """+4% and -2% are 3% off on average, and 1% above the forecast."""
    # Arrange
    rows = [
        (date(2026, 4, 1), "tokyo", 0.04),
        (date(2026, 4, 2), "tokyo", -0.02),
        (date(2026, 4, 3), "tokyo", None),
        (date(2026, 4, 1), "okinawa", None),
    ]
    conn.register(
        RELATION,
        pl.DataFrame(
            rows,
            schema=["target_date", "area_name", "day_ahead_peak_forecast_error_ratio"],
            orient="row",
        ),
    )

    # Act
    frame = fetch_forecast_errors(conn, usage_relation=RELATION)

    # Assert
    assert frame["area_name"].to_list() == ["tokyo"]
    assert frame["mean_abs_error_pct"].to_list() == pytest.approx([3.0])
    assert frame["mean_error_pct"].to_list() == pytest.approx([1.0])
    assert frame["day_count"].to_list() == [2]
