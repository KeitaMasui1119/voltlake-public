"""Transform OCCTO area demand actuals from bronze into silver.

Bronze is wide and all strings, every revision of each (target_date,
time_slot), the 24 hourly rows and two daily summaries per day, ten areas plus
the ten-area total. Silver is long: one row per (target_date, hour_of_day,
area) for the hourly rows only, from the latest revision by ingestion_time,
with ``demand_mwh`` as a double (the source has decimals, e.g. 2501.5). The
ten-area total and the daily summaries are left out; they are sums and maxima
of what silver holds. The write is a window replace over the dates staged.

Source: 電力広域的運営推進機関 系統情報サービス (需要実績・日別); silver is
unpivoted and typed from it. Design: docs/design/occto-area-demand-actuals.md.
"""

from __future__ import annotations

import logging
import os
from dataclasses import dataclass
from datetime import date

import duckdb
import polars as pl

from common.duckdb_utils import create_duckdb_connection, iceberg_scan_relation
from common.iceberg.catalog import get_catalog, table_location
from common.iceberg_window_write import (
    WindowWriteResult,
    date_window,
    write_window_replace,
)
from common.repo_paths import ICEBERG_SCHEMA_ROOT
from common.utils import gen_uuid
from pipeline.occto.occto_area_demand_common import AREA_CODES, HOURLY_SLOT_PATTERN
from pipeline.occto.source_to_raw_occto_area_demand_actuals import DATASET_NAME

logger = logging.getLogger(__name__)

BRONZE_NAMESPACE = "bronze"
SILVER_NAMESPACE = "silver"
TARGET_DATE_COLUMN = "target_date"
DELIVERY_TIMEZONE = "Asia/Tokyo"
SILVER_KEY_COLUMNS = ("target_date", "hour_of_day", "area")


def default_schema_path() -> str:
    return str(ICEBERG_SCHEMA_ROOT / "silver" / DATASET_NAME / f"{DATASET_NAME}.csv")


def _date_filter(from_date: date | None, to_date: date | None) -> str:
    conditions = []
    if from_date is not None:
        conditions.append(f"target_date_d >= DATE '{from_date.isoformat()}'")
    if to_date is not None:
        conditions.append(f"target_date_d <= DATE '{to_date.isoformat()}'")
    return "".join(f"\n              AND {c}" for c in conditions)


def extract_occto_area_demand_frame(
    conn: duckdb.DuckDBPyConnection,
    *,
    source_relation: str,
    from_date: date | None = None,
    to_date: date | None = None,
) -> pl.DataFrame:
    """Keep the latest hourly rows, unpivot the ten areas, type the values."""
    areas = ", ".join(AREA_CODES)
    return conn.sql(f"""
        WITH hourly AS (
            SELECT
                CAST(try_strptime(target_date, '%Y-%m-%d') AS DATE) AS target_date_d,
                CAST(regexp_extract(time_slot, '{HOURLY_SLOT_PATTERN}', 1) AS INTEGER)
                    AS hour_of_day,
                {areas},
                ingestion_time
            FROM {source_relation}
            WHERE regexp_full_match(time_slot, '{HOURLY_SLOT_PATTERN}'){
        _date_filter(from_date, to_date)
    }
        ),
        latest AS (
            SELECT * EXCLUDE (ingestion_time) FROM hourly
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY target_date_d, hour_of_day
                ORDER BY ingestion_time DESC NULLS LAST
            ) = 1
        ),
        long AS (
            -- INCLUDE NULLS: an hour whose value is blank stays as a null row
            -- instead of disappearing.
            FROM latest
            UNPIVOT INCLUDE NULLS (demand_text FOR area IN ({areas}))
        )
        SELECT
            target_date_d AS target_date,
            hour_of_day,
            area,
            (CAST(target_date_d AS TIMESTAMP) + hour_of_day * INTERVAL 1 HOUR)
                AT TIME ZONE '{DELIVERY_TIMEZONE}' AS delivery_datetime,
            TRY_CAST(demand_text AS DOUBLE) AS demand_mwh
        FROM long
        ORDER BY target_date, hour_of_day, area
    """).pl()


@dataclass(frozen=True)
class OcctoAreaDemandBronzeToSilverResult:
    execution_id: str
    write: WindowWriteResult
    written_dates: frozenset[date]


def run_bronze_to_silver_occto_area_demand_actuals(
    *,
    catalog_name: str,
    schema_path: str | None = None,
    from_date: date | None = None,
    to_date: date | None = None,
    execution_id: str | None = None,
) -> OcctoAreaDemandBronzeToSilverResult:
    """Rebuild silver for ``from_date``..``to_date`` (default: every bronze date).

    The bronze location is derived from the catalog's warehouse, never written
    down here, so the same code reads dev's bronze with dev's catalog.
    """
    run_execution_id = execution_id or gen_uuid()
    catalog = get_catalog(catalog_name)
    conn = create_duckdb_connection()
    try:
        bronze_location = table_location(
            catalog_name, BRONZE_NAMESPACE, DATASET_NAME, os.environ
        )
        frame = extract_occto_area_demand_frame(
            conn,
            source_relation=iceberg_scan_relation(bronze_location),
            from_date=from_date,
            to_date=to_date,
        )
        write = write_window_replace(
            catalog,
            table_identifier=f"{SILVER_NAMESPACE}.{DATASET_NAME}",
            schema_path=schema_path or default_schema_path(),
            frame=frame,
            key_cols=SILVER_KEY_COLUMNS,
            overwrite_filter=date_window(
                TARGET_DATE_COLUMN, frame, from_date=from_date, to_date=to_date
            ),
            execution_id=run_execution_id,
        )
    finally:
        conn.close()
    return OcctoAreaDemandBronzeToSilverResult(
        execution_id=run_execution_id,
        write=write,
        written_dates=frozenset(frame[TARGET_DATE_COLUMN].unique().to_list()),
    )
