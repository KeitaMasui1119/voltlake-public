"""reconcile_jma_raw_log: snapshots the Worker saved reach the ingestion log.

The Worker writes snapshots and never the log; this is the one place those
snapshots get their log rows, so bronze (which reads the log) can find them.
"""

from __future__ import annotations

import hashlib
import io
import json
from datetime import UTC, datetime
from typing import cast

import polars as pl
from _storage_doubles import SingleWriterConditionalPut

from common.raw_ingestion_log import (
    DEFAULT_INGESTION_LOG_KEY,
    append_ingestion_log_entry,
    list_unprocessed_raw_objects,
)
from common.storage_client import ObjectStorageClient
from pipeline.jma.jma_raw_reconcile import reconcile_jma_raw_log

BUCKET = "bucket"
BODY = b'[{"reportDatetime": "2026-11-28T05:00:00+09:00"}]'


class FakeStorage(SingleWriterConditionalPut):
    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
        self.uploads: list[str] = []

    def get_object_or_none(self, bucket_name: str, object_name: str) -> bytes | None:
        return self.objects.get(object_name)

    def get_object(self, bucket_name: str, object_name: str) -> bytes:
        return self.objects[object_name]

    def list_keys(self, bucket_name: str, prefix: str = "") -> list[str]:
        return sorted(key for key in self.objects if key.startswith(prefix))

    def upload_bytes(
        self, *, bucket_name: str, object_name: str, body: bytes, content_type: str
    ) -> None:
        self.objects[object_name] = body
        self.uploads.append(object_name)

    def read_log(self) -> pl.DataFrame:
        return pl.read_parquet(io.BytesIO(self.objects[DEFAULT_INGESTION_LOG_KEY]))


def _client(storage: FakeStorage) -> ObjectStorageClient:
    """The fake, typed as the client it stands in for."""
    return cast("ObjectStorageClient", storage)


def _key(office: str, stamp: str) -> str:
    return f"raw/jma/forecast/office={office}/ingested_at={stamp}/forecast.json"


def _worker_snapshot(
    storage: FakeStorage, office: str, stamp: str, *, with_metadata: bool = True
) -> str:
    """Write a snapshot the way the Worker does."""
    key = _key(office, stamp)
    storage.objects[key] = BODY
    if with_metadata:
        storage.objects[key.replace("forecast.json", "metadata.json")] = json.dumps(
            {
                "source_url": f"https://example.invalid/{office}.json",
                "ingested_at": f"{stamp[:4]}-{stamp[4:6]}-{stamp[6:8]}"
                f"T{stamp[9:11]}:{stamp[11:13]}:{stamp[13:15]}+00:00",
                "office_code": office,
                "sha256": hashlib.sha256(BODY).hexdigest(),
                "content_length": len(BODY),
                "etag": '"abc"',
                "last_modified": "Sat, 28 Nov 2026 08:00:00 GMT",
            }
        ).encode()
    return key


def test_adds_a_pending_row_for_a_snapshot_the_log_does_not_name() -> None:
    storage = FakeStorage()
    key = _worker_snapshot(storage, "130000", "20261128T080509")

    added = reconcile_jma_raw_log(_client(storage), BUCKET, execution_id="run-1")

    assert added == 1
    row = storage.read_log().row(0, named=True)
    assert row["dataset"] == "jma_forecast"
    assert row["file_path"] == key
    assert row["file_hash"] == hashlib.sha256(BODY).hexdigest()
    assert row["content_length"] == len(BODY)
    assert row["etag"] == '"abc"'
    assert row["bronze_status"] == "pending"
    assert row["is_latest"] is True
    assert row["execution_id"] == "run-1"
    assert row["snapshot_date"] == "2026-11-28"  # 17:05 JST


def test_is_idempotent_and_does_not_rewrite_the_log_when_nothing_is_missing() -> None:
    storage = FakeStorage()
    _worker_snapshot(storage, "130000", "20261128T080509")
    reconcile_jma_raw_log(_client(storage), BUCKET)
    uploads_after_first = len(storage.uploads)

    assert reconcile_jma_raw_log(_client(storage), BUCKET) == 0

    assert len(storage.uploads) == uploads_after_first
    assert storage.read_log().height == 1


def test_leaves_a_snapshot_the_python_scraper_logged_alone() -> None:
    storage = FakeStorage()
    python_key = _worker_snapshot(storage, "130000", "20261128T020509")
    append_ingestion_log_entry(
        _client(storage),
        BUCKET,
        dataset="jma_forecast",
        ingested_at=datetime(2026, 11, 28, 2, 5, 9, tzinfo=UTC),
        file_hash=hashlib.sha256(BODY).hexdigest(),
        file_path=python_key,
        content_length=len(BODY),
        execution_id="python-run",
        snapshot_date="2026-11-28",
        scope_prefix="raw/jma/forecast/office=130000/",
    )
    worker_key = _worker_snapshot(storage, "130000", "20261128T080509")

    added = reconcile_jma_raw_log(_client(storage), BUCKET, execution_id="reconcile")

    assert added == 1
    log = storage.read_log().sort("file_path")
    assert log["file_path"].to_list() == [python_key, worker_key]
    assert log["execution_id"].to_list() == ["python-run", "reconcile"]


def test_latest_is_the_newest_snapshot_per_office() -> None:
    storage = FakeStorage()
    _worker_snapshot(storage, "130000", "20261128T020509")
    _worker_snapshot(storage, "130000", "20261128T080509")
    _worker_snapshot(storage, "270000", "20261128T020509")

    reconcile_jma_raw_log(_client(storage), BUCKET)

    latest = {
        row["file_path"]: row["is_latest"]
        for row in storage.read_log().iter_rows(named=True)
    }
    assert latest[_key("130000", "20261128T020509")] is False
    assert latest[_key("130000", "20261128T080509")] is True
    assert latest[_key("270000", "20261128T020509")] is True


def test_does_not_touch_another_datasets_rows() -> None:
    storage = FakeStorage()
    append_ingestion_log_entry(
        _client(storage),
        BUCKET,
        dataset="jepx_spot_price",
        ingested_at=datetime(2026, 11, 28, 4, 20, tzinfo=UTC),
        file_hash="h",
        file_path="raw/jepx/spot/2026.csv",
        content_length=1,
        execution_id="jepx-run",
        fiscal_year=2026,
    )
    _worker_snapshot(storage, "130000", "20261128T080509")

    reconcile_jma_raw_log(_client(storage), BUCKET)

    jepx = storage.read_log().filter(pl.col("dataset") == "jepx_spot_price")
    assert jepx.height == 1
    assert jepx["is_latest"].to_list() == [True]
    assert jepx["bronze_status"].to_list() == ["pending"]


def test_builds_the_row_from_the_snapshot_when_metadata_is_missing() -> None:
    storage = FakeStorage()
    key = _worker_snapshot(storage, "130000", "20261128T080509", with_metadata=False)

    assert reconcile_jma_raw_log(_client(storage), BUCKET) == 1

    row = storage.read_log().row(0, named=True)
    assert row["file_path"] == key
    assert row["file_hash"] == hashlib.sha256(BODY).hexdigest()
    assert row["content_length"] == len(BODY)
    assert row["etag"] is None
    assert row["ingested_at"] == "2026-11-28T08:05:09+00:00"


def test_ignores_keys_that_are_not_snapshots() -> None:
    storage = FakeStorage()
    storage.objects["raw/jma/forecast/manifests/office=130000/latest.json"] = b"{}"
    storage.objects[
        "raw/jma/forecast/office=130000/ingested_at=20261128T080509/metadata.json"
    ] = b"{}"

    assert reconcile_jma_raw_log(_client(storage), BUCKET) == 0
    assert DEFAULT_INGESTION_LOG_KEY not in storage.objects


def test_reconciled_snapshots_are_pending_for_bronze() -> None:
    storage = FakeStorage()
    first = _worker_snapshot(storage, "130000", "20261128T020509")
    second = _worker_snapshot(storage, "130000", "20261128T080509")

    reconcile_jma_raw_log(_client(storage), BUCKET)

    # Both, oldest first, though only the newer one is is_latest.
    assert list_unprocessed_raw_objects(_client(storage), BUCKET, "jma_forecast") == [
        first,
        second,
    ]
