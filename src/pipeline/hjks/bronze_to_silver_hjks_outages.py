"""HJKS outage list: bronze-to-silver transform, keeping every version.

An outage is one (plant code, plant name, unit name, start time). The publisher
revises it by adding a row with a later 最終更新日時, and bronze holds every such
row. Silver keeps them all too: ``version_no`` counts a row's place in its
outage's history and ``is_latest_version`` marks the newest, so "what was known
on a given day" and "what the outage turned out to be" are both a filter away.

``is_latest_version`` of an old row flips when a revision arrives, so no window
of the table is safe to leave alone. Silver is rebuilt whole on every run
(about 60,000 rows), which also makes the run idempotent.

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
from pipeline.hjks.hjks_common import AREA_NAMES
from pipeline.hjks.source_to_raw_hjks_outages import DATASET_NAME

logger = logging.getLogger(__name__)

BRONZE_NAMESPACE = "bronze"
SILVER_NAMESPACE = "silver"
DEFAULT_SCHEMA_PATH = str(
    ICEBERG_SCHEMA_ROOT / "silver" / "hjks_outages" / "hjks_outages.csv"
)

# One outage, and one row of it.
# The plant name is part of the unit: two plants can share a plant code (code
# 45002 is both 奥矢作第一 and 奥矢作第二, each with 1号機 to 3号機), and keying on
# code and unit name alone merged 286 outages of different units.
OUTAGE_KEY = ("plant_code", "plant_name", "unit_name", "outage_start")
SILVER_KEY_COLUMNS = (*OUTAGE_KEY, "source_updated_at", "row_hash")

_TIMESTAMP_FORMAT = "%Y/%m/%d %H:%M"
_DATE_FORMAT = "%Y/%m/%d"
_PUBLISHED_TIME_ZONE = "Asia/Tokyo"
_OUTLOOK_VALUES = {"あり": True, "なし": False}

_TEXT_COLUMNS = (
    "area",
    "operator_name",
    "plant_code",
    "plant_name",
    "plant_type",
    "unit_name",
    "authorized_output",
    "outage_category",
    "outage_kind",
    "reduced_output",
    "outage_start",
    "recovery_outlook",
    "recovery_date",
    "cause",
    "source_updated_at",
)


def blank_to_null(column: str) -> pl.Expr:
    trimmed = pl.col(column).str.strip_chars()
    return pl.when(trimmed == "").then(None).otherwise(trimmed).alias(column)


def published_timestamp(column: str) -> pl.Expr:
    """``YYYY/MM/DD HH:MM`` in JST, as an instant (UTC)."""
    return (
        pl.col(column)
        .str.strptime(pl.Datetime("us"), _TIMESTAMP_FORMAT, strict=True)
        .dt.replace_time_zone(_PUBLISHED_TIME_ZONE)
        .dt.convert_time_zone("UTC")
        .alias(column)
    )


def require_known(frame: pl.DataFrame, column: str, allowed: set[str]) -> None:
    unknown = sorted(set(frame[column].drop_nulls().to_list()) - allowed)
    if unknown:
        raise ValueError(
            f"Unexpected {column} value(s) in the HJKS outage list: {unknown!r}"
        )


def build_silver_frame(bronze: pl.DataFrame) -> pl.DataFrame:
    """Type the bronze rows and number each outage's versions.

    Text is trimmed and blank becomes null. A value the transform has no mapping
    for (an area, a 復旧見通し) fails the run rather than passing through, so a
    new publisher spelling is looked at instead of silently kept. Nothing is
    dropped: every bronze row is one silver row.
    """
    cleaned = bronze.select(
        *[blank_to_null(column) for column in _TEXT_COLUMNS],
        "row_hash",
        "ingestion_time",
        "source_data",
    )
    for column in (*OUTAGE_KEY, "area", "outage_category", "source_updated_at"):
        if cleaned[column].null_count():
            raise ValueError(f"The HJKS outage list has a row with no {column}")
    require_known(cleaned, "area", set(AREA_NAMES))
    require_known(cleaned, "recovery_outlook", set(_OUTLOOK_VALUES))

    typed = cleaned.select(
        "plant_code",
        "plant_name",
        "unit_name",
        published_timestamp("outage_start"),
        published_timestamp("source_updated_at"),
        "row_hash",
        pl.col("area").replace_strict(AREA_NAMES).alias("area_name"),
        "operator_name",
        "plant_type",
        pl.col("authorized_output")
        .cast(pl.Int64, strict=True)
        .alias("authorized_output_kw"),
        "outage_category",
        "outage_kind",
        pl.col("reduced_output").cast(pl.Int64, strict=True).alias("reduced_output_kw"),
        pl.col("recovery_outlook")
        .replace_strict(_OUTLOOK_VALUES, return_dtype=pl.Boolean)
        .alias("has_recovery_outlook"),
        pl.col("recovery_date")
        .str.strptime(pl.Date, _DATE_FORMAT, strict=True)
        .alias("recovery_date"),
        "cause",
        "source_data",
        "ingestion_time",
    )

    # Order within an outage: the publisher's own update time first, then the
    # order bronze first saw the rows, then the hash, so the numbering is the
    # same on every run.
    numbered = (
        typed.sort([*OUTAGE_KEY, "source_updated_at", "ingestion_time", "row_hash"])
        .with_columns(
            pl.col("row_hash")
            .cum_count()
            .over(OUTAGE_KEY)
            .cast(pl.Int32)
            .alias("version_no")
        )
        .with_columns(
            (pl.col("version_no") == pl.col("version_no").max().over(OUTAGE_KEY)).alias(
                "is_latest_version"
            )
        )
    )
    return numbered.drop("ingestion_time")


def extract_bronze_frame(conn, *, source_relation: str) -> pl.DataFrame:
    columns = ", ".join([*_TEXT_COLUMNS, "row_hash", "ingestion_time", "source_data"])
    return conn.sql(f"SELECT {columns} FROM {source_relation}").pl()


@dataclass(frozen=True)
class HjksOutagesBronzeToSilverResult:
    execution_id: str
    write: WindowWriteResult


def run_bronze_to_silver_hjks_outages(
    *,
    catalog_name: str,
    schema_path: str = DEFAULT_SCHEMA_PATH,
    execution_id: str | None = None,
) -> HjksOutagesBronzeToSilverResult:
    """Rebuild silver from bronze.

    The whole table is the window: see the module docstring. ``catalog_name`` has
    no default on purpose, and bronze's location is derived from the catalog's
    warehouse, so the same code reads dev's bronze with the dev catalog and prd's
    with prd's.
    """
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
    logger.info("HJKS outages silver rebuilt: %d rows", write.rows_written)
    return HjksOutagesBronzeToSilverResult(execution_id=run_execution_id, write=write)
