"""Transform JEPX spot price data from the bronze layer into silver tables.

DuckDB reads the bronze Iceberg table directly, casts and deduplicates the
rows, derives the delivery timestamp, and PyIceberg replaces the affected
delivery window in the three silver tables. Daily and full-refresh runs share
this code path; the only difference is the fiscal year filter.

The write is a window replace rather than a row-level upsert. ``upsert()``
builds a match predicate holding every join key in the source frame and scans
the target table with it, so its cost grows with both the batch and the table.
At roughly 56k keys against a 3.3M row area table that scan exhausted memory
and killed the process. The staging relation already holds the complete,
deduplicated set of rows for the window being loaded, so replacing that window
reaches the same result without ever building that predicate.

Replacing rather than merging changes one behaviour: a delivery key whose
newest bronze row fails validation is dropped from the frame, and because the
whole window is rewritten from the frame alone, that key disappears from silver
instead of keeping the value an earlier run wrote. Silver therefore mirrors what
bronze currently says rather than accumulating the last-known-good value; the
run logs a warning naming every violation that caused it.
"""

from __future__ import annotations

import logging
import os
from dataclasses import dataclass
from datetime import date

import duckdb
import polars as pl
from pyiceberg.expressions import (
    And,
    BooleanExpression,
    GreaterThanOrEqual,
    LessThan,
    LessThanOrEqual,
    LiteralPredicate,
)

from common.duckdb_utils import (
    create_duckdb_connection,
    fetch_row,
    iceberg_scan_relation,
)
from common.iceberg.catalog import get_catalog, table_location
from common.iceberg_window_write import (
    WindowWriteResult,
    column_bound,
    ensure_unique_keys,
    write_window_replace,
)
from common.repo_paths import ICEBERG_SCHEMA_ROOT
from common.target_env import target_catalog
from common.utils import gen_uuid

logger = logging.getLogger(__name__)


DEFAULT_SILVER_SCHEMA_DIR = str(ICEBERG_SCHEMA_ROOT / "silver" / "jepx_spot_price")

STAGING_RELATION = "jepx_silver_staging"

# The column every silver table is windowed on.
#
# All three tables are partitioned on `year(delivery_date)`, taken from the
# schema CSVs' `partition_transform` column by `build_partition_spec()`, so
# the window delete prunes whole partitions. Before that spec existed Iceberg
# could only prune on each data file's min/max metrics: a file straddling the
# window boundary was rewritten rather than dropped, which made a scoped run's
# write cost scale with the table's entire history instead of with the window.
# A single-fiscal-year run now rewrites exactly the one file for that year.
# See docs/tasks/tasks.md section 8.1 for the migration and its measurements.
DELIVERY_DATE_COLUMN = "delivery_date"

# A time code identifies a 30-minute slot and denotes its START time in JST.
# Time code 1 covers 00:00-00:30 and is stored as 00:00 JST (15:00 UTC the
# previous day). If JEPX ever turns out to label slots by their end time,
# every row shifts by exactly one slot and only SLOT_OFFSET needs to change.
SLOT_MINUTES = 30
SLOT_OFFSET = 1
DELIVERY_TIMEZONE = "Asia/Tokyo"
MIN_TIME_CODE = 1
MAX_TIME_CODE = 48

# JEPX prices carry two decimal places. Casting them to an integer type does
# not fail in DuckDB, it rounds, so the decimal type here is what keeps the
# fractional part from being silently discarded.
PRICE_TYPE = "DECIMAL(32, 3)"
FISCAL_YEAR_START_MONTH = 4

AREA_NAMES = (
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
AREA_PRICE_COLUMNS = tuple(f"area_price_{name}" for name in AREA_NAMES)
VOLUME_COLUMNS = (
    "selling_bid_volume",
    "purchase_bid_volume",
    "contracted_volume",
)
BLOCK_COLUMNS = (
    "block_selling_bid_volume",
    "block_selling_contracted_volume",
    "block_purchase_bid_volume",
    "block_purchase_contracted_volume",
)


@dataclass(frozen=True)
class BronzeToSilverResult:
    """Outcome of one bronze-to-silver run.

    ``staged_row_count`` covers every row the staging relation held, valid or
    not, which is what separates "bronze had nothing in scope" from "bronze
    had rows and validation rejected them". Without it a run whose
    ``delivery_date`` stopped parsing reports dropped=0 and written=0 -- the
    fiscal year filter discards those rows before validation ever sees them --
    and looks exactly like a legitimately empty scope.
    """

    execution_id: str
    writes: list[WindowWriteResult]
    dropped_row_count: int
    staged_row_count: int

    @property
    def valid_row_count(self) -> int:
        """Staged rows that passed validation and are written to silver."""
        return self.staged_row_count - self.dropped_row_count

    def rows_written_to(self, table_identifier: str) -> int | None:
        """Return how many rows one target received, or None if it was absent."""
        for write in self.writes:
            if write.table_identifier == table_identifier:
                return write.rows_written
        return None


def _build_fiscal_year_filter(fiscal_year: int | None) -> str:
    """Build the WHERE clause that narrows a run to one fiscal year."""
    if fiscal_year is None:
        return ""
    year = int(fiscal_year)
    return (
        f"WHERE delivery_date_d >= DATE '{year}-{FISCAL_YEAR_START_MONTH:02d}-01' "
        f"AND delivery_date_d < DATE '{year + 1}-{FISCAL_YEAR_START_MONTH:02d}-01'"
    )


def _build_typed_projection() -> str:
    """Build the cast expressions that turn bronze strings into typed values."""
    expressions = [
        "COALESCE("
        "try_strptime(delivery_date, '%Y-%m-%d'), "
        "try_strptime(delivery_date, '%Y/%m/%d')"
        ") AS delivery_date_d",
        "TRY_CAST(time_code AS INTEGER) AS time_code_i",
    ]
    for column in (*VOLUME_COLUMNS, *BLOCK_COLUMNS):
        expressions.append(
            f"TRY_CAST(REPLACE({column}, ',', '') AS BIGINT) AS {column}"
        )
    for column in ("system_price", *AREA_PRICE_COLUMNS):
        expressions.append(
            f"TRY_CAST(REPLACE({column}, ',', '') AS {PRICE_TYPE}) AS {column}"
        )
    expressions.extend(["source_data", "ingestion_time", "execution_id"])
    return ",\n        ".join(expressions)


def _build_violation_expression() -> str:
    """Build the list expression that records why a row is not usable."""
    area_price_list = ", ".join(AREA_PRICE_COLUMNS)
    checks = [
        "CASE WHEN delivery_date_d IS NULL THEN 'delivery_date_null' END",
        "CASE WHEN time_code_i IS NULL THEN 'time_code_null' END",
        f"CASE WHEN time_code_i NOT BETWEEN {MIN_TIME_CODE} AND {MAX_TIME_CODE} "
        "THEN 'time_code_out_of_range' END",
        "CASE WHEN system_price < 0 THEN 'system_price_negative' END",
        f"CASE WHEN list_min([{area_price_list}]) < 0 THEN 'area_price_negative' END",
    ]
    joined = ",\n            ".join(checks)
    return f"list_filter([\n            {joined}\n        ], lambda x : x IS NOT NULL)"


def build_staging_relation(
    conn: duckdb.DuckDBPyConnection,
    *,
    source_relation: str,
    fiscal_year: int | None = None,
) -> None:
    """Cast, deduplicate and validate bronze rows into a staging relation.

    ``source_relation`` is a relation name so that tests can pass a locally
    registered frame in place of ``iceberg_scan``.
    """
    passthrough = ",\n    ".join(
        (*VOLUME_COLUMNS, *BLOCK_COLUMNS, "system_price", *AREA_PRICE_COLUMNS)
    )
    conn.execute(f"""
CREATE OR REPLACE TEMP TABLE {STAGING_RELATION} AS
WITH bronze_raw AS (
    SELECT * FROM {source_relation}
),
typed AS (
    SELECT
        {_build_typed_projection()}
    FROM bronze_raw
),
deduplicated AS (
    SELECT *
    FROM typed
    {_build_fiscal_year_filter(fiscal_year)}
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY delivery_date_d, time_code_i
        ORDER BY ingestion_time DESC NULLS LAST, execution_id DESC NULLS LAST
    ) = 1
),
validated AS (
    SELECT
        *,
        {_build_violation_expression()} AS violations
    FROM deduplicated
)
SELECT
    CAST(delivery_date_d AS DATE) AS delivery_date,
    time_code_i AS time_code,
    (delivery_date_d + ((time_code_i - {SLOT_OFFSET}) * INTERVAL {SLOT_MINUTES} MINUTE))
        AT TIME ZONE '{DELIVERY_TIMEZONE}' AS delivery_datetime,
    {passthrough},
    source_data,
    violations
FROM validated
""")


def count_staged_rows(conn: duckdb.DuckDBPyConnection) -> int:
    """Count every staged row, whether or not it passed validation."""
    row = fetch_row(conn, f"SELECT count(*) FROM {STAGING_RELATION}")
    return int(row[0]) if row else 0


def count_dropped_rows(conn: duckdb.DuckDBPyConnection) -> int:
    """Count staged rows excluded from silver because they failed validation."""
    row = fetch_row(
        conn, f"SELECT count(*) FROM {STAGING_RELATION} WHERE len(violations) > 0"
    )
    return int(row[0]) if row else 0


def summarize_violations(conn: duckdb.DuckDBPyConnection) -> dict[str, int]:
    """Return how many rows hit each violation reason."""
    rows = conn.execute(f"""
        SELECT reason, count(*) AS row_count
        FROM (SELECT unnest(violations) AS reason FROM {STAGING_RELATION})
        GROUP BY reason
        ORDER BY row_count DESC
    """).fetchall()
    return {reason: int(count) for reason, count in rows}


def extract_base_frame(conn: duckdb.DuckDBPyConnection) -> pl.DataFrame:
    """Select the base measures for valid staged rows."""
    columns = ",\n            ".join(("system_price", *VOLUME_COLUMNS))
    return conn.sql(f"""
        SELECT
            delivery_date,
            time_code,
            delivery_datetime,
            {columns},
            source_data
        FROM {STAGING_RELATION}
        WHERE len(violations) = 0
    """).pl()


def extract_block_frame(conn: duckdb.DuckDBPyConnection) -> pl.DataFrame:
    """Select the block volumes for valid staged rows."""
    columns = ",\n            ".join(BLOCK_COLUMNS)
    return conn.sql(f"""
        SELECT
            delivery_date,
            time_code,
            delivery_datetime,
            {columns},
            source_data
        FROM {STAGING_RELATION}
        WHERE len(violations) = 0
    """).pl()


def extract_area_frame(conn: duckdb.DuckDBPyConnection) -> pl.DataFrame:
    """Unpivot the per-area price columns into one row per area.

    The inner SELECT narrows the columns before UNPIVOT because DuckDB
    carries every unlisted column through, which would otherwise pull the
    block volumes into this frame.
    """
    area_columns = ",\n                   ".join(AREA_PRICE_COLUMNS)
    return conn.sql(f"""
        WITH source AS (
            SELECT delivery_date,
                   time_code,
                   delivery_datetime,
                   source_data,
                   {area_columns}
            FROM {STAGING_RELATION}
            WHERE len(violations) = 0
        ),
        area_unpivoted AS (
            SELECT delivery_date,
                   time_code,
                   delivery_datetime,
                   source_data,
                   area_price_column,
                   area_price
            FROM source
            UNPIVOT (
                area_price FOR area_price_column IN ({", ".join(AREA_PRICE_COLUMNS)})
            )
        )
        SELECT
            delivery_date,
            time_code,
            delivery_datetime,
            split_part(area_price_column, '_', 3) AS area_name,
            area_price,
            source_data
        FROM area_unpivoted
    """).pl()


def resolve_staged_delivery_range(
    conn: duckdb.DuckDBPyConnection,
) -> tuple[date, date] | None:
    """Return the delivery date bounds of the staged rows that passed validation."""
    row = fetch_row(
        conn,
        f"""
        SELECT min(delivery_date), max(delivery_date)
        FROM {STAGING_RELATION}
        WHERE len(violations) = 0
    """,
    )
    if row is None or row[0] is None:
        return None
    return row[0], row[1]


def delivery_date_bound(
    predicate: type[LiteralPredicate], boundary: date
) -> BooleanExpression:
    """Build one delivery-date comparison against ``boundary``."""
    return column_bound(DELIVERY_DATE_COLUMN, predicate, boundary)


def build_delivery_window(
    *,
    fiscal_year: int | None,
    staged_range: tuple[date, date] | None,
) -> BooleanExpression | None:
    """Build the predicate identifying the silver rows this run replaces.

    A fiscal year spans April 1 through the following March 31, so scoping to
    it clears any stale row in that window even when the new snapshot covers
    fewer days. Without a fiscal year the window falls back to exactly what was
    staged, which keeps a full-refresh run from touching anything it did not
    rebuild.
    """
    if fiscal_year is not None:
        return And(
            left=delivery_date_bound(
                GreaterThanOrEqual, date(fiscal_year, FISCAL_YEAR_START_MONTH, 1)
            ),
            right=delivery_date_bound(
                LessThan, date(fiscal_year + 1, FISCAL_YEAR_START_MONTH, 1)
            ),
        )
    if staged_range is None:
        return None
    earliest, latest = staged_range
    return And(
        left=delivery_date_bound(GreaterThanOrEqual, earliest),
        right=delivery_date_bound(LessThanOrEqual, latest),
    )


def run_bronze_to_silver_jepx_spot_price(
    *,
    catalog_name: str | None = None,
    bronze_location: str | None = None,
    schema_dir: str = DEFAULT_SILVER_SCHEMA_DIR,
    fiscal_year: int | None = None,
    execution_id: str | None = None,
) -> BronzeToSilverResult:
    """Run the full bronze-to-silver transformation for JEPX spot prices."""
    catalog_name = catalog_name or target_catalog()
    source_relation = iceberg_scan_relation(
        bronze_location
        or table_location(catalog_name, "bronze", "jepx_spot_price", os.environ)
    )
    run_execution_id = execution_id or gen_uuid()
    catalog = get_catalog(catalog_name)

    conn = create_duckdb_connection()
    try:
        build_staging_relation(
            conn,
            source_relation=source_relation,
            fiscal_year=fiscal_year,
        )

        staged_row_count = count_staged_rows(conn)
        dropped_row_count = count_dropped_rows(conn)
        if dropped_row_count:
            logger.warning(
                (
                    "Dropped %s invalid rows; their delivery keys are removed "
                    "from silver because the window is replaced by the valid "
                    "rows alone: %s"
                ),
                dropped_row_count,
                summarize_violations(conn),
            )

        overwrite_filter = build_delivery_window(
            fiscal_year=fiscal_year,
            staged_range=resolve_staged_delivery_range(conn),
        )

        targets = (
            (
                "silver.jepx_spot_price_base",
                ("delivery_date", "time_code"),
                extract_base_frame(conn),
            ),
            (
                "silver.jepx_spot_price_block",
                ("delivery_date", "time_code"),
                extract_block_frame(conn),
            ),
            (
                "silver.jepx_spot_price_area",
                ("delivery_date", "time_code", "area_name"),
                extract_area_frame(conn),
            ),
        )

        # Each table is replaced in its own transaction, so a key collision
        # discovered while writing the third target would leave the first two
        # already rebuilt against the new snapshot. Validate every frame before
        # touching any table.
        for identifier, key_cols, frame in targets:
            if not frame.is_empty():
                ensure_unique_keys(
                    frame, key_cols=key_cols, table_identifier=identifier
                )

        writes = [
            write_window_replace(
                catalog,
                table_identifier=identifier,
                schema_path=f"{schema_dir}/{identifier.split('.')[-1]}.csv",
                frame=frame,
                key_cols=key_cols,
                overwrite_filter=overwrite_filter,
                execution_id=run_execution_id,
            )
            for identifier, key_cols, frame in targets
        ]
    finally:
        conn.close()

    return BronzeToSilverResult(
        execution_id=run_execution_id,
        writes=writes,
        dropped_row_count=dropped_row_count,
        staged_row_count=staged_row_count,
    )
