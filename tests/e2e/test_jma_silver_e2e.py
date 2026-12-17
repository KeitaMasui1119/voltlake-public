"""JMA forecast raw -> bronze -> silver on a moto S3 server (issue #146).

The two real Tokyo snapshots go through the bronze run, and the silver run
then reads bronze with DuckDB's iceberg_scan -- the path the unit tests swap
for a registered frame -- and writes the four silver tables.
"""

from __future__ import annotations

from datetime import date

import polars as pl
import pytest
from pyiceberg.catalog import Catalog

from common.storage_client import ObjectStorageClient
from pipeline.bronze.source_to_bronze_jma_forecast import (
    run_source_to_bronze_jma_forecast,
)
from pipeline.silver.bronze_to_silver_jma_forecast import (
    AREA_MAPPING_TABLE,
    DAILY_TABLE,
    POP_TABLE,
    TEMP_TABLE,
    run_bronze_to_silver_jma_forecast,
)

SILVER_TABLES = (DAILY_TABLE, POP_TABLE, TEMP_TABLE, AREA_MAPPING_TABLE)


def _table(catalog: Catalog, identifier: str) -> pl.DataFrame:
    arrow = catalog.load_table(identifier).scan().to_arrow()
    return pl.from_arrow(arrow)  # type: ignore[return-value]


@pytest.fixture
def run_silver(
    raw_snapshots: list[str], jma_catalog: Catalog, bucket_name: str, catalog_name: str
):
    run_source_to_bronze_jma_forecast(ObjectStorageClient(), bucket_name)

    def run():
        return run_bronze_to_silver_jma_forecast(
            catalog_name=catalog_name,
            bronze_location=f"s3://{bucket_name}/bronze/jma_forecast",
        )

    return run


def test_silver_writes_all_four_tables(run_silver, jma_catalog: Catalog) -> None:
    result = run_silver()

    written = {write.table_identifier: write.rows_written for write in result.writes}
    assert set(written) == set(SILVER_TABLES)
    assert all(rows > 0 for rows in written.values())
    for identifier in SILVER_TABLES:
        assert _table(jma_catalog, identifier).height == written[identifier]

    assert _table(jma_catalog, AREA_MAPPING_TABLE).height == 10
    daily = _table(jma_catalog, DAILY_TABLE)
    assert set(daily["area_name"]) == {"tokyo"}
    assert set(daily["status"]) == {"loaded"}
    # the 05:00 and 17:00 issuances both forecast 11-01: history is kept
    same_day = daily.filter(
        (pl.col("source_kind") == "short")
        & (pl.col("forecast_date") == date(2026, 11, 1))
    )
    assert same_day["report_datetime"].n_unique() == 2


def test_running_silver_again_changes_nothing(run_silver, jma_catalog: Catalog) -> None:
    run_silver()
    first = {t: _table(jma_catalog, t).height for t in SILVER_TABLES}

    run_silver()

    assert {t: _table(jma_catalog, t).height for t in SILVER_TABLES} == first
