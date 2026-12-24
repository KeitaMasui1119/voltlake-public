"""HJKS unit list: bronze-to-silver transform, keeping every version.

A unit is one (plant code, plant name, unit name). The publisher revises it by
adding a row with a later 最終更新日時 (a new authorized output, say), and bronze
holds every such row; silver keeps them all with ``version_no`` and
``is_latest_version``, as the outage list does. A unit that has ended drops out of
the published list, so its newest row stays ``is_latest_version`` with the end date
it last had; nothing here infers that it ended.

Silver is rebuilt whole on every run (about 520 rows).

Design: docs/design/hjks-outages.md (issue #205).
"""

from __future__ import annotations

import logging
import os
from dataclasses import dataclass

import polars as pl
from pyiceberg.expressions import AlwaysTrue

from common.duckdb_utils import create_duckdb_connection, iceberg_scan_relation
from common.iceberg.catalog import get_catalog, table_location
from common.iceberg_window_write import WindowWriteResult, write_window_replace
from common.repo_paths import ICEBERG_SCHEMA_ROOT
from common.utils import gen_uuid
from pipeline.hjks.bronze_to_silver_hjks_outages import (
    blank_to_null,
    published_timestamp,
    require_known,
)
from pipeline.hjks.hjks_common import AREA_NAMES, UNIT_COLUMN_NAMES
from pipeline.hjks.source_to_raw_hjks_units import DATASET_NAME

logger = logging.getLogger(__name__)

BRONZE_NAMESPACE = "bronze"
SILVER_NAMESPACE = "silver"
DEFAULT_SCHEMA_PATH = str(
    ICEBERG_SCHEMA_ROOT / "silver" / "hjks_units" / "hjks_units.csv"
)

UNIT_KEY = ("plant_code", "plant_name", "unit_name")
SILVER_KEY_COLUMNS = (*UNIT_KEY, "source_updated_at", "row_hash")

_DATE_FORMAT = "%Y/%m/%d"
_DATE_COLUMNS = ("next_output_start_date", "operation_start_date", "operation_end_date")


def build_silver_frame(bronze: pl.DataFrame) -> pl.DataFrame:
    """Type the bronze rows and number each unit's versions.

    Text is trimmed and blank becomes null. An unknown area, or a row with no key
    column, fails the run rather than passing through. Nothing is dropped: every
    bronze row is one silver row.
    """
    cleaned = bronze.select(
        *[blank_to_null(column) for column in UNIT_COLUMN_NAMES],
        "row_hash",
        "ingestion_time",
        "source_data",
    )
    for column in (*UNIT_KEY, "area", "source_updated_at"):
        if cleaned[column].null_count():
            raise ValueError(f"The HJKS unit list has a row with no {column}")
    require_known(cleaned, "area", set(AREA_NAMES))

    typed = cleaned.select(
        *UNIT_KEY,
        published_timestamp("source_updated_at"),
        "row_hash",
        pl.col("area").replace_strict(AREA_NAMES).alias("area_name"),
        "operator_name",
        "plant_type",
        pl.col("authorized_output")
        .cast(pl.Int64, strict=True)
        .alias("authorized_output_kw"),
        pl.col("next_authorized_output")
        .cast(pl.Int64, strict=True)
        .alias("next_authorized_output_kw"),
        *[
            pl.col(column).str.strptime(pl.Date, _DATE_FORMAT, strict=True)
            for column in _DATE_COLUMNS
        ],
        "source_data",
        "ingestion_time",
    )

    numbered = (
        typed.sort([*UNIT_KEY, "source_updated_at", "ingestion_time", "row_hash"])
        .with_columns(
            pl.col("row_hash")
            .cum_count()
            .over(UNIT_KEY)
            .cast(pl.Int32)
            .alias("version_no")
        )
        .with_columns(
            (pl.col("version_no") == pl.col("version_no").max().over(UNIT_KEY)).alias(
                "is_latest_version"
            )
        )
    )
    return numbered.drop("ingestion_time")


def extract_bronze_frame(conn, *, source_relation: str) -> pl.DataFrame:
    columns = ", ".join(
        [*UNIT_COLUMN_NAMES, "row_hash", "ingestion_time", "source_data"]
    )
    return conn.sql(f"SELECT {columns} FROM {source_relation}").pl()


@dataclass(frozen=True)
class HjksUnitsBronzeToSilverResult:
    execution_id: str
    write: WindowWriteResult


def run_bronze_to_silver_hjks_units(
    *,
    catalog_name: str,
    schema_path: str = DEFAULT_SCHEMA_PATH,
    execution_id: str | None = None,
) -> HjksUnitsBronzeToSilverResult:
    """Rebuild silver from bronze; the whole table is the window."""
    run_execution_id = execution_id or gen_uuid()
    catalog = get_catalog(catalog_name)

    conn = create_duckdb_connection()
    try:
        bronze_location = table_location(
            catalog_name, BRONZE_NAMESPACE, DATASET_NAME, os.environ
        )
        bronze = extract_bronze_frame(
            conn, source_relation=iceberg_scan_relation(bronze_location)
        )
    finally:
        conn.close()

    write = write_window_replace(
        catalog,
        table_identifier=f"{SILVER_NAMESPACE}.{DATASET_NAME}",
        schema_path=schema_path,
        frame=build_silver_frame(bronze),
        key_cols=SILVER_KEY_COLUMNS,
        overwrite_filter=AlwaysTrue(),
        execution_id=run_execution_id,
    )
    logger.info("HJKS units silver rebuilt: %d rows", write.rows_written)
    return HjksUnitsBronzeToSilverResult(execution_id=run_execution_id, write=write)
