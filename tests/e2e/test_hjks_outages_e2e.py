"""HJKS outages raw -> bronze -> silver on an in-process S3.

The CSV snapshots are hand-made in the publisher's layout and saved with an
ingestion log entry, as the scraper does; storage, the log, the Iceberg catalog
and both writes are the real ones, against moto and a catalog in tmp_path
(tests/e2e/conftest.py). Nothing here reaches R2 or HJKS.
"""

from __future__ import annotations

import csv
import gzip
import io
from datetime import UTC, datetime
from pathlib import Path

import polars as pl
import pytest
from pyiceberg.catalog import Catalog

from common.iceberg.catalog import get_catalog, provision_table
from common.raw_ingestion_log import NoSnapshotFoundError, append_ingestion_log_entry
from common.repo_paths import ICEBERG_SCHEMA_ROOT
from common.storage_client import ObjectStorageClient
from pipeline.hjks.bronze_to_silver_hjks_outages import (
    run_bronze_to_silver_hjks_outages,
)
from pipeline.hjks.hjks_common import ENCODING, SOURCE_COLUMNS
from pipeline.hjks.raw_to_bronze_hjks_outages import run_raw_to_bronze_hjks_outages

SILVER = "silver.hjks_outages"
SILVER_CSV = ICEBERG_SCHEMA_ROOT / "silver" / "hjks_outages" / "hjks_outages.csv"


def _row(start: str, updated: str, unit: str = "1号機") -> list[str]:
    return [
        "東京",
        "テスト発電株式会社",
        "99999",
        "テスト発電所",
        "水力",
        unit,
        "300000",
        "計画停止",
        "停止・その他",
        "",
        start,
        "あり",
        "2026/12/31",
        "点検",
        updated,
    ]


UNTOUCHED = _row("2026/12/01 09:00", "2026/11/20 10:00", unit="2号機")
BEFORE = _row("2026/12/15 13:00", "2026/12/12 10:00")
# The publisher moved the start: BEFORE leaves the CSV and this row replaces it.
AFTER = _row("2026/12/15 12:22", "2026/12/13 10:00")


def _save_snapshot(bucket: str, day: int, *rows: list[str]) -> str:
    text = io.StringIO()
    writer = csv.writer(text)
    writer.writerow(SOURCE_COLUMNS)
    writer.writerows([[*row, ""] for row in rows])
    ingested_at = datetime(2026, 12, day, 14, 40, tzinfo=UTC)
    key = (
        f"raw/hjks/outages/ingested_at={ingested_at:%Y%m%dT%H%M%S}/"
        f"hjks_outages_202612{day}.csv.gz"
    )
    body = gzip.compress(text.getvalue().encode(ENCODING))
    client = ObjectStorageClient()
    client.upload_bytes(
        bucket_name=bucket,
        object_name=key,
        body=body,
        content_type="application/gzip",
    )
    append_ingestion_log_entry(
        client,
        bucket,
        dataset="hjks_outages",
        ingested_at=ingested_at,
        file_hash=f"hash-{day}",
        file_path=key,
        content_length=len(body),
        execution_id="test",
        snapshot_date=f"2026-12-{day}",
    )
    return key


def _to_bronze(bucket: str, catalog_name: str) -> int:
    return run_raw_to_bronze_hjks_outages(ObjectStorageClient(), bucket, catalog_name)


def _to_silver(bucket: str, catalog_name: str) -> None:
    run_bronze_to_silver_hjks_outages(
        ObjectStorageClient(), bucket, catalog_name=catalog_name
    )


def _silver(catalog_name: str) -> pl.DataFrame:
    arrow = get_catalog(catalog_name).load_table(SILVER).scan().to_arrow()
    frame = pl.from_arrow(arrow)
    assert isinstance(frame, pl.DataFrame)
    return frame.sort("unit_name", "source_updated_at")


def test_a_row_that_left_the_csv_stays_in_silver_but_is_flagged(
    provisioned_catalog: Catalog, bucket_name: str, catalog_name: str
) -> None:
    _save_snapshot(bucket_name, 12, UNTOUCHED, BEFORE)
    assert _to_bronze(bucket_name, catalog_name) == 2
    _to_silver(bucket_name, catalog_name)
    assert _silver(catalog_name)["is_in_latest_snapshot"].to_list() == [True, True]

    _save_snapshot(bucket_name, 13, UNTOUCHED, AFTER)
    assert _to_bronze(bucket_name, catalog_name) == 1
    _to_silver(bucket_name, catalog_name)

    silver = _silver(catalog_name)
    assert silver["unit_name"].to_list() == ["1号機", "1号機", "2号機"]
    assert silver["is_in_latest_snapshot"].to_list() == [False, True, True]
    assert silver["is_latest_version"].to_list() == [True, True, True]


def test_a_table_made_before_the_column_gets_it_from_an_ordinary_run(
    provisioned_catalog: Catalog,
    bucket_name: str,
    catalog_name: str,
    tmp_path: Path,
) -> None:
    """What the first scheduled run after the merge does: no manual step."""
    old_csv = tmp_path / "hjks_outages_before.csv"
    lines = SILVER_CSV.read_text(encoding="utf-8").splitlines(keepends=True)
    old_csv.write_text(
        "".join(line for line in lines if ",is_in_latest_snapshot," not in line),
        encoding="utf-8",
    )
    provision_table(provisioned_catalog, SILVER, str(old_csv))
    before = provisioned_catalog.load_table(SILVER).schema().column_names
    assert "is_in_latest_snapshot" not in before
    _save_snapshot(bucket_name, 12, UNTOUCHED, BEFORE)
    _to_bronze(bucket_name, catalog_name)

    _to_silver(bucket_name, catalog_name)

    schema = provisioned_catalog.load_table(SILVER).schema()
    assert schema.column_names == [*before, "is_in_latest_snapshot"]
    assert not schema.find_field("is_in_latest_snapshot").required
    assert _silver(catalog_name)["is_in_latest_snapshot"].to_list() == [True, True]


def test_silver_is_left_alone_when_no_snapshot_is_processed(
    provisioned_catalog: Catalog, bucket_name: str, catalog_name: str
) -> None:
    _save_snapshot(bucket_name, 12, UNTOUCHED, BEFORE)
    _to_bronze(bucket_name, catalog_name)
    _to_silver(bucket_name, catalog_name)
    silver_before = _silver(catalog_name)
    ObjectStorageClient().delete_file(bucket_name, "metadata/raw_ingestion_log.parquet")

    with pytest.raises(NoSnapshotFoundError):
        _to_silver(bucket_name, catalog_name)

    assert _silver(catalog_name).equals(silver_before)
