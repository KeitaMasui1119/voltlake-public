"""Gold-layer reads for the power system page.

As in ``queries.py``, relation names are parameters so tests can register local
frames, and nothing here imports Streamlit.
"""

from __future__ import annotations

import os

import duckdb
import polars as pl

from common.iceberg.catalog import table_location
from common.target_env import target_catalog
from dashboard.queries import fiscal_year_of, iceberg

# The columns of gold.area_supply_demand_daily that make up a day's supply, in
# the order the chart lists them.
SOURCES: dict[str, str] = {
    "nuclear_mwh": "原子力",
    "thermal_mwh": "火力",
    "hydro_mwh": "水力",
    "geothermal_mwh": "地熱",
    "biomass_mwh": "バイオマス",
    "solar_mwh": "太陽光",
    "wind_mwh": "風力",
}


def gold_relation(table: str) -> str:
    """The DuckDB relation of a published gold table of the target catalog."""
    return iceberg(table_location(target_catalog(), "gold", table, os.environ))


def fetch_market_areas(
    conn: duckdb.DuckDBPyConnection, *, market_relation: str
) -> list[str]:
    """List the areas with a price, in a stable order."""
    rows = conn.execute(
        f"SELECT DISTINCT area_name FROM {market_relation} ORDER BY area_name"
    ).fetchall()
    return [row[0] for row in rows]


def fetch_fiscal_years(
    conn: duckdb.DuckDBPyConnection, *, market_relation: str, outage_relation: str
) -> tuple[list[int], int | None]:
    """Every fiscal year with a price or an outage, newest first, and the latest priced.

    Outages are published a year ahead, so the newest year has no price yet and
    is a poor one to open the page on.
    """
    years = conn.execute(f"""
        SELECT DISTINCT {fiscal_year_of("target_date")} AS fiscal_year
        FROM (
            SELECT target_date FROM {market_relation}
            UNION ALL
            SELECT target_date FROM {outage_relation}
        )
        ORDER BY fiscal_year DESC
    """).fetchall()
    latest = conn.execute(
        f"SELECT max({fiscal_year_of('target_date')}) FROM {market_relation}"
    ).fetchall()
    return [int(row[0]) for row in years], latest[0][0]


def fetch_market_days(
    conn: duckdb.DuckDBPyConnection,
    *,
    market_relation: str,
    fiscal_year: int,
    area_name: str,
) -> pl.DataFrame:
    """Price, demand, renewables and outages of one area, one row per day.

    A day whose demand is not complete has null there, and stays null.
    """
    return conn.sql(
        f"""
        SELECT
            target_date,
            avg_price,
            demand_mwh / 1000 AS demand_gwh,
            100 * renewable_to_demand_ratio AS renewable_pct,
            outage_mw
        FROM {market_relation}
        WHERE {fiscal_year_of("target_date")} = {int(fiscal_year)}
          AND area_name = ?
        ORDER BY target_date
    """,
        params=[area_name],
    ).pl()


def fetch_outage_days(
    conn: duckdb.DuckDBPyConnection,
    *,
    outage_relation: str,
    fiscal_year: int,
    area_name: str,
) -> pl.DataFrame:
    """Capacity out of service per day by the kind of outage, over all fuels."""
    return conn.sql(
        f"""
        SELECT
            target_date,
            sum(planned_outage_mw) AS planned_outage_mw,
            sum(unplanned_outage_mw) AS unplanned_outage_mw,
            sum(output_reduction_mw) AS output_reduction_mw,
            sum(outage_mw) AS outage_mw,
            CAST(sum(unit_count) AS BIGINT) AS unit_count
        FROM {outage_relation}
        WHERE {fiscal_year_of("target_date")} = {int(fiscal_year)}
          AND area_name = ?
        GROUP BY target_date
        ORDER BY target_date
    """,
        params=[area_name],
    ).pl()


def fetch_source_shares(
    conn: duckdb.DuckDBPyConnection,
    *,
    supply_relation: str,
    fiscal_year: int,
    area_name: str,
) -> pl.DataFrame:
    """Each source's output as a percentage of the month's demand.

    Sums are divided once, over the days that have both the source and the
    demand: a mean of daily percentages would weight a light day like a heavy
    one, and a source left blank on some days would read low.
    """
    columns = ", ".join(SOURCES)
    return conn.sql(
        f"""
        WITH long AS (
            UNPIVOT (
                SELECT target_date, demand_mwh, {columns}
                FROM {supply_relation}
                WHERE {fiscal_year_of("target_date")} = {int(fiscal_year)}
                  AND area_name = ?
            )
            ON {columns} INTO NAME source VALUE generation_mwh
        )
        SELECT
            CAST(date_trunc('month', target_date) AS DATE) AS month,
            source,
            sum(generation_mwh) / 1000 AS generation_gwh,
            100 * sum(generation_mwh) / nullif(sum(demand_mwh), 0) AS demand_pct,
            count(*) AS day_count
        FROM long
        WHERE demand_mwh IS NOT NULL
        GROUP BY ALL
        ORDER BY month, source
    """,
        params=[area_name],
    ).pl()


def fetch_forecast_errors(
    conn: duckdb.DuckDBPyConnection, *, usage_relation: str
) -> pl.DataFrame:
    """Mean absolute error of the day-ahead peak demand forecast, in percent."""
    return conn.sql(f"""
        SELECT
            CAST(date_trunc('month', target_date) AS DATE) AS month,
            area_name,
            100 * avg(abs(day_ahead_peak_forecast_error_ratio)) AS mean_abs_error_pct,
            100 * avg(day_ahead_peak_forecast_error_ratio) AS mean_error_pct,
            count(*) AS day_count
        FROM {usage_relation}
        WHERE day_ahead_peak_forecast_error_ratio IS NOT NULL
        GROUP BY ALL
        ORDER BY month, area_name
    """).pl()
