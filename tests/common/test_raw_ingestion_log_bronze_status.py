"""Unit tests for the bronze-side ingestion log helpers.

``list_unprocessed_raw_objects`` exists for the JMA forecast: its log rows
carry no fiscal year, and ``is_latest`` names only each office's newest
snapshot, so a bronze run that looked for the latest row would skip every
issuance fetched since its last run. ``mark_raw_objects_processed`` marks a
whole batch in one rewrite, because every rewrite of the log races the
scheduled scrape.
"""

from __future__ import annotations

import io
from datetime import UTC, datetime
from typing import cast

import polars as pl
from _storage_doubles import SingleWriterConditionalPut

from common.raw_ingestion_log import (
    DEFAULT_INGESTION_LOG_KEY,
    INGESTION_LOG_SCHEMA,
    list_unprocessed_raw_objects,
    mark_raw_object_processed,
    mark_raw_objects_processed,
)
from common.storage_client import ObjectStorageClient

PROCESSED_AT = datetime(2026, 11, 1, 6, 0, 0, tzinfo=UTC)


class FakeStorage(SingleWriterConditionalPut):
    """In-memory stand-in for ObjectStorageClient's get/put of the log parquet."""

    def __init__(self, initial: pl.DataFrame | None = None) -> None:
        self.objects: dict[str, bytes] = {}
        self.uploads = 0
        if initial is not None:
            buffer = io.BytesIO()
            initial.write_parquet(buffer)
            self.objects[DEFAULT_INGESTION_LOG_KEY] = buffer.getvalue()

    def get_object_or_none(self, bucket_name: str, object_name: str) -> bytes | None:
        return self.objects.get(object_name)

    def upload_bytes(
        self, *, bucket_name: str, object_name: str, body: bytes, content_type: str
    ) -> None:
        self.uploads += 1
        self.objects[object_name] = body

    def read_log(self) -> pl.DataFrame:
        return pl.read_parquet(io.BytesIO(self.objects[DEFAULT_INGESTION_LOG_KEY]))


def _client(storage: FakeStorage) -> ObjectStorageClient:
    """The fake implements only the two calls the log helpers make."""
    return cast(ObjectStorageClient, storage)


def _row(
    file_path: str,
    *,
    dataset: str = "jma_forecast",
    ingested_at: str = "2026-10-31T15:54:09+00:00",
    is_latest: bool = True,
    bronze_status: str = "pending",
) -> dict[str, object]:
    return {
        "dataset": dataset,
        "fiscal_year": None,
        "snapshot_date": "2026-11-01",
        "ingested_at": ingested_at,
        "file_hash": "hash",
        "file_path": file_path,
        "content_length": 1,
        "etag": None,
        "last_modified": None,
        "is_latest": is_latest,
        "bronze_status": bronze_status,
        "bronze_processed_at": None,
        "execution_id": "exec",
    }


def _log(*rows: dict[str, object]) -> pl.DataFrame:
    return pl.DataFrame(list(rows), schema=INGESTION_LOG_SCHEMA)


def test_list_unprocessed_returns_superseded_snapshots_too() -> None:
    # Arrange: the 05:00 snapshot was superseded by the 17:00 one
    storage = FakeStorage(
        _log(
            _row(
                "a/0500.json", ingested_at="2026-10-30T23:26:48+00:00", is_latest=False
            ),
            _row("a/1700.json", ingested_at="2026-10-31T15:54:09+00:00"),
        )
    )

    # Act
    keys = list_unprocessed_raw_objects(_client(storage), "bucket", "jma_forecast")

    # Assert: both, oldest first
    assert keys == ["a/0500.json", "a/1700.json"]


def test_list_unprocessed_skips_processed_rows_and_other_datasets() -> None:
    storage = FakeStorage(
        _log(
            _row("a/done.json", bronze_status="processed"),
            _row("b/other.csv", dataset="occto_unit_generation_actuals"),
            _row("a/todo.json"),
        )
    )

    keys = list_unprocessed_raw_objects(_client(storage), "bucket", "jma_forecast")

    assert keys == ["a/todo.json"]


def test_list_unprocessed_returns_each_key_once() -> None:
    storage = FakeStorage(_log(_row("a/dup.json"), _row("a/dup.json")))

    assert list_unprocessed_raw_objects(_client(storage), "bucket", "jma_forecast") == [
        "a/dup.json"
    ]


def test_list_unprocessed_returns_empty_list_without_a_log() -> None:
    assert (
        list_unprocessed_raw_objects(_client(FakeStorage()), "bucket", "jma_forecast")
        == []
    )


def test_mark_processed_marks_only_the_given_keys_in_one_upload() -> None:
    # Arrange
    storage = FakeStorage(
        _log(
            _row("a/1.json"),
            _row("a/2.json"),
            _row("a/3.json"),
            _row("b/other.csv", dataset="occto_unit_generation_actuals"),
        )
    )

    # Act
    marked = mark_raw_objects_processed(
        _client(storage), "bucket", ["a/1.json", "a/3.json"], processed_at=PROCESSED_AT
    )

    # Assert
    assert marked == 2
    assert storage.uploads == 1
    log = storage.read_log()
    status = dict(zip(log["file_path"], log["bronze_status"], strict=True))
    assert status == {
        "a/1.json": "processed",
        "a/2.json": "pending",
        "a/3.json": "processed",
        "b/other.csv": "pending",
    }
    processed_at = log.filter(pl.col("file_path") == "a/1.json")["bronze_processed_at"]
    assert processed_at.item() == PROCESSED_AT.isoformat()


def test_mark_processed_does_not_rewrite_the_log_when_nothing_matches() -> None:
    storage = FakeStorage(_log(_row("a/1.json")))

    assert (
        mark_raw_objects_processed(_client(storage), "bucket", ["a/missing.json"]) == 0
    )
    assert storage.uploads == 0


def test_mark_processed_handles_a_missing_log() -> None:
    assert (
        mark_raw_objects_processed(_client(FakeStorage()), "bucket", ["a/1.json"]) == 0
    )


def test_single_key_wrapper_keeps_its_bool_contract() -> None:
    storage = FakeStorage(_log(_row("a/1.json")))

    assert mark_raw_object_processed(_client(storage), "bucket", "a/1.json") is True
    assert (
        mark_raw_object_processed(_client(storage), "bucket", "a/missing.json") is False
    )
    assert storage.read_log()["bronze_status"].to_list() == ["processed"]
