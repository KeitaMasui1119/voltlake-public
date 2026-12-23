"""The JEPX gold monthly summary and price events.

Two tables that sit beside ``daily``, ``period_profile`` and ``area_spread``
(see ``silver_to_gold_jepx_spot_price``), both cut from the same join of an
area price with its system price:

- ``gold.jepx_spot_price_monthly`` is one row per month and area. It is
  aggregated from the silver slots, not rolled up from ``daily``: the median,
  the 5th and 95th percentiles and the standard deviation cannot be combined
  from daily values, so a roll-up would give the wrong number. It carries
  ``day_count`` so a partial month (the current one) is visible, and it does
  not store a year-over-year ratio -- that needs the previous year, which a
  fiscal-year run does not scan, and a stored ratio would go stale when the
  previous year is rebuilt. A reader computes it from two rows.
- ``gold.jepx_spot_price_events`` is one row per run of consecutive slots at
  or above the spike threshold (``SPIKE``) or at or below the price floor
  (``FLOOR``). An event never crosses midnight: it is cut at the delivery date,
  so a fiscal-year run and a full rebuild produce the same rows, and the
  durations of a day add up to the daily counters.

Design: docs/design/jepx-gold-monthly-events.md.
"""

from __future__ import annotations

from datetime import date

import duckdb
import polars as pl

from common.duckdb_utils import fetch_row
from pipeline.jepx.jepx_gold_sql import (
    FLOOR_THRESHOLD,
    PRICE_TYPE,
    SPIKE_THRESHOLD,
    event_counts,
    joined_cte,
    price_aggregates,
)

MONTHLY_TABLE_IDENTIFIER = "gold.jepx_spot_price_monthly"
MONTHLY_KEY_COLUMNS = ("delivery_month", "area_name")
MONTHLY_MONTH_COLUMN = "delivery_month"
MONTHLY_STAGING_RELATION = "jepx_gold_monthly_staging"

EVENTS_TABLE_IDENTIFIER = "gold.jepx_spot_price_events"
EVENTS_KEY_COLUMNS = ("delivery_date", "area_name", "event_type", "start_time_code")
EVENTS_STAGING_RELATION = "jepx_gold_events_staging"

EVENT_TYPE_SPIKE = "SPIKE"
EVENT_TYPE_FLOOR = "FLOOR"

# Silver slots are half-hours; an event ends where its last slot ends.
SLOT_MINUTES = 30

# Lineage for the audit columns, the same as the other gold tables.
SOURCE_DATA = "silver.jepx_spot_price_area+silver.jepx_spot_price_base"


def build_monthly_relation(
    conn: duckdb.DuckDBPyConnection,
    *,
    area_relation: str,
    base_relation: str,
    fiscal_year: int | None = None,
) -> None:
    """Roll the silver slots up to one row per month and area.

    ``time_code_count`` counts slots, so a complete month holds
    ``48 * days in the month`` and the total over all months equals the total
    of the daily table. ``day_count`` is the number of distinct delivery dates.
    """
    conn.execute(f"""
CREATE OR REPLACE TEMP TABLE {MONTHLY_STAGING_RELATION} AS
WITH joined AS ({
        joined_cte(
            area_relation=area_relation,
            base_relation=base_relation,
            fiscal_year=fiscal_year,
        )
    })
SELECT
    CAST(date_trunc('month', delivery_date) AS DATE) AS {MONTHLY_MONTH_COLUMN},
    area_name,
    {price_aggregates()},
    CAST(min(area_price) AS {PRICE_TYPE}) AS min_price,
    CAST(max(area_price) AS {PRICE_TYPE}) AS max_price,
    -- Population, not sample, as in the daily table: the month's slots are
    -- the whole population.
    CAST(stddev_pop(area_price) AS {PRICE_TYPE}) AS stddev_price,
    CAST(max(abs(spread)) AS {PRICE_TYPE}) AS max_abs_spread,
    {event_counts("time_code_count")},
    CAST(count(*) AS INTEGER) AS time_code_count,
    CAST(count(DISTINCT delivery_date) AS INTEGER) AS day_count
FROM joined
GROUP BY {MONTHLY_MONTH_COLUMN}, area_name
""")


def build_events_relation(
    conn: duckdb.DuckDBPyConnection,
    *,
    area_relation: str,
    base_relation: str,
    fiscal_year: int | None = None,
) -> None:
    """Find the runs of consecutive spike or floor slots within each day.

    A run is a gaps-and-islands: within one (delivery date, area, type), the
    difference between a slot's time code and its row number is constant while
    the time codes are consecutive, and changes at any gap. Grouping by it gives
    one row per run. Because the partition includes the delivery date, no run
    can cross midnight.
    """
    conn.execute(f"""
CREATE OR REPLACE TEMP TABLE {EVENTS_STAGING_RELATION} AS
WITH joined AS ({
        joined_cte(
            area_relation=area_relation,
            base_relation=base_relation,
            fiscal_year=fiscal_year,
        )
    }),
flagged AS (
    SELECT
        delivery_date,
        area_name,
        time_code,
        delivery_datetime,
        area_price,
        CASE
            WHEN area_price >= {SPIKE_THRESHOLD} THEN '{EVENT_TYPE_SPIKE}'
            WHEN area_price <= {FLOOR_THRESHOLD} THEN '{EVENT_TYPE_FLOOR}'
        END AS event_type
    FROM joined
),
numbered AS (
    SELECT
        *,
        time_code - row_number() OVER (
            PARTITION BY delivery_date, area_name, event_type
            ORDER BY time_code
        ) AS run_id
    FROM flagged
    WHERE event_type IS NOT NULL
)
SELECT
    delivery_date,
    area_name,
    event_type,
    CAST(min(time_code) AS INTEGER) AS start_time_code,
    CAST(max(time_code) AS INTEGER) AS end_time_code,
    min(delivery_datetime) AS start_datetime,
    max(delivery_datetime) + INTERVAL {SLOT_MINUTES} MINUTE AS end_datetime,
    CAST(count(*) AS INTEGER) AS duration_time_codes,
    -- The extreme of the event: the highest price of a spike, the lowest of
    -- a floor run.
    CAST(
        CASE WHEN event_type = '{EVENT_TYPE_SPIKE}'
            THEN max(area_price) ELSE min(area_price) END AS {PRICE_TYPE}
    ) AS peak_price,
    CAST(avg(area_price) AS {PRICE_TYPE}) AS avg_price,
    CAST(
        CASE WHEN event_type = '{EVENT_TYPE_SPIKE}'
            THEN {SPIKE_THRESHOLD} ELSE {FLOOR_THRESHOLD} END AS {PRICE_TYPE}
    ) AS threshold_price
FROM numbered
GROUP BY delivery_date, area_name, event_type, run_id
""")


def extract_monthly_frame(conn: duckdb.DuckDBPyConnection) -> pl.DataFrame:
    """Select the staged monthly rows, stamped with their lineage."""
    return conn.sql(f"""
        SELECT *, '{SOURCE_DATA}' AS source_data FROM {MONTHLY_STAGING_RELATION}
    """).pl()


def extract_events_frame(conn: duckdb.DuckDBPyConnection) -> pl.DataFrame:
    """Select the staged events, stamped with their lineage."""
    return conn.sql(f"""
        SELECT *, '{SOURCE_DATA}' AS source_data FROM {EVENTS_STAGING_RELATION}
    """).pl()


def resolve_staged_month_range(
    conn: duckdb.DuckDBPyConnection,
) -> tuple[date, date] | None:
    """Return the month bounds of the staged monthly rows."""
    row = fetch_row(
        conn,
        f"SELECT min({MONTHLY_MONTH_COLUMN}), max({MONTHLY_MONTH_COLUMN}) "
        f"FROM {MONTHLY_STAGING_RELATION}",
    )
    if row is None or row[0] is None:
        return None
    return row[0], row[1]
