"""Transform area supply-demand (eria_jukyu) from bronze into silver.

Bronze keeps every revision of a 30-minute slot, as strings. Silver is one row
per (target_date, slot_of_day): the latest revision by ingestion_time, with the
values typed (MW, the unit the source uses; the older supply_demand_actuals
tables are in 10,000 kW, ten times larger), the slot numbered 0-47 and its start
as a JST timestamp. The write is a window replace over the dates staged.

Design: docs/design/area-supply-demand.md.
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
from pipeline.area_supply_demand.area_supply_demand_common import (
    AREAS,
    VALUE_COLUMN_NAMES,
)

logger = logging.getLogger(__name__)

TARGET_DATE_COLUMN = "target_date"
DELIVERY_TIMEZONE = "Asia/Tokyo"
BRONZE_NAMESPACE = "bronze"
SILVER_NAMESPACE = "silver"
SLOT_MINUTES = 30

SILVER_KEY_COLUMNS = ("target_date", "slot_of_day")


def default_schema_path(area: str) -> str:
    name = AREAS[area].dataset_name
    return str(ICEBERG_SCHEMA_ROOT / "silver" / "area_supply_demand" / f"{name}.csv")


def _build_target_date_filter(from_date: date | None, to_date: date | None) -> str:
    conditions = []
    if from_date is not None:
        conditions.append(f"target_date_d >= DATE '{from_date.isoformat()}'")
    if to_date is not None:
        conditions.append(f"target_date_d <= DATE '{to_date.isoformat()}'")
    if not conditions:
        return ""
    return "WHERE " + " AND ".join(conditions)


def extract_area_supply_demand_frame(
    conn: duckdb.DuckDBPyConnection,
    *,
    source_relation: str,
    from_date: date | None = None,
    to_date: date | None = None,
) -> pl.DataFrame:
    """Cast bronze rows, keep the latest revision per slot, and derive the slot
    number and its start time from target_time and target_date."""
    typed_select = ",\n                ".join(
        f"TRY_CAST({c} AS BIGINT) AS {c}" for c in VALUE_COLUMN_NAMES
    )
    final_select = ",\n            ".join(VALUE_COLUMN_NAMES)
    filter_clause = _build_target_date_filter(from_date, to_date)

    return conn.sql(f"""
        WITH typed AS (
            SELECT
                try_strptime(target_date, '%Y-%m-%d') AS target_date_d,
                CAST(split_part(target_time, ':', 1) AS INTEGER) AS hour_of_day,
                CAST(split_part(target_time, ':', 2) AS INTEGER) AS minute_of_hour,
                {typed_select},
                ingestion_time
            FROM {source_relation}
        ),
        deduplicated AS (
            SELECT * FROM typed
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY target_date_d, hour_of_day, minute_of_hour
                ORDER BY ingestion_time DESC NULLS LAST
            ) = 1
        )
        SELECT
            CAST(target_date_d AS DATE) AS target_date,
            hour_of_day * 2 + minute_of_hour // {SLOT_MINUTES} AS slot_of_day,
            (
                target_date_d
                + hour_of_day * INTERVAL 1 HOUR
                + minute_of_hour * INTERVAL 1 MINUTE
            ) AT TIME ZONE '{DELIVERY_TIMEZONE}' AS delivery_datetime,
            {final_select}
        FROM deduplicated
        {filter_clause}
    """).pl()


def find_newest_value_date(frame: pl.DataFrame) -> date | None:
    """The newest target date whose area demand holds a real value.

    An area's demand is never zero, so a zero counts as a placeholder too.
    """
    dates = frame.filter(pl.col("demand_mw") > 0)[TARGET_DATE_COLUMN]
    return max(dates.to_list(), default=None)


@dataclass(frozen=True)
class AreaSupplyDemandBronzeToSilverResult:
    execution_id: str
    write: WindowWriteResult
    # Some files carry blank rows up to the end of the month, so the newest row
    # does not tell how far the values reach; this does.
    newest_value_date: date | None


def run_bronze_to_silver_area_supply_demand(
    *,
    area: str,
    catalog_name: str,
    schema_path: str | None = None,
    from_date: date | None = None,
    to_date: date | None = None,
    execution_id: str | None = None,
) -> AreaSupplyDemandBronzeToSilverResult:
    """Run the bronze-to-silver transform for one area.

    `catalog_name` has no default on purpose. The bronze table's location is not
    written down here either: it is derived from the catalog's warehouse, so the
    same code reads dev's bronze with the dev catalog and prd's with prd's.
    """
    config = AREAS[area]
    run_execution_id = execution_id or gen_uuid()
    catalog = get_catalog(catalog_name)

    conn = create_duckdb_connection()
    try:
        bronze_location = table_location(
            catalog_name, BRONZE_NAMESPACE, config.dataset_name, os.environ
        )
        frame = extract_area_supply_demand_frame(
            conn,
            source_relation=iceberg_scan_relation(bronze_location),
            from_date=from_date,
            to_date=to_date,
        )

        overwrite_filter = date_window(
            TARGET_DATE_COLUMN, frame, from_date=from_date, to_date=to_date
        )

        write = write_window_replace(
            catalog,
            table_identifier=f"{SILVER_NAMESPACE}.{config.dataset_name}",
            schema_path=schema_path or default_schema_path(area),
            frame=frame,
            key_cols=SILVER_KEY_COLUMNS,
            overwrite_filter=overwrite_filter,
            execution_id=run_execution_id,
        )
    finally:
        conn.close()

    return AreaSupplyDemandBronzeToSilverResult(
        execution_id=run_execution_id,
        write=write,
        newest_value_date=find_newest_value_date(frame),
    )
