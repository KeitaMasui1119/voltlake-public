"""``newest_processed_raw_object``: the snapshot bronze is up to date with.

HJKS silver compares its rows with the newest CSV. That has to be the newest
one bronze has loaded: a pending snapshot holds rows bronze does not have yet.
"""

from __future__ import annotations

import io
import logging

import polars as pl
import pytest
from _storage_doubles import SingleWriterConditionalPut

from common.raw_ingestion_log import (
    INGESTION_LOG_SCHEMA,
    NoSnapshotFoundError,
    newest_processed_raw_object,
)


class _LogStorage(SingleWriterConditionalPut):
    """Serves one ingestion log; it is only ever read here."""

    def __init__(self, *rows: tuple[str, str, str, str | None]) -> None:
        self._payload: bytes | None = None
        if rows:
            names = ("dataset", "ingested_at", "file_path", "bronze_status")
            frame = pl.DataFrame(
                [dict(zip(names, row, strict=True)) for row in rows],
                schema={name: INGESTION_LOG_SCHEMA[name] for name in names},
            )
            buffer = io.BytesIO()
            frame.write_parquet(buffer)
            self._payload = buffer.getvalue()

    def get_object_or_none(self, bucket_name: str, object_name: str) -> bytes | None:
        return self._payload


def test_the_newest_processed_snapshot_of_the_dataset_is_returned() -> None:
    storage = _LogStorage(
        ("hjks_outages", "2026-12-13T05:00:00+00:00", "raw/13", "processed"),
        ("hjks_outages", "2026-12-12T08:00:00+00:00", "raw/12", "processed"),
        ("hjks_units", "2026-12-14T08:00:00+00:00", "raw/units", "processed"),
    )

    assert newest_processed_raw_object(storage, "bucket", "hjks_outages") == "raw/13"  # pyright: ignore[reportArgumentType]


@pytest.mark.parametrize("status", ["pending", None])
def test_a_newer_unprocessed_snapshot_is_passed_over_with_a_warning(
    status: str | None, caplog: pytest.LogCaptureFixture
) -> None:
    storage = _LogStorage(
        ("hjks_outages", "2026-12-12T08:00:00+00:00", "raw/12", "processed"),
        ("hjks_outages", "2026-12-13T05:00:00+00:00", "raw/13", status),
    )

    with caplog.at_level(logging.WARNING):
        key = newest_processed_raw_object(storage, "bucket", "hjks_outages")  # pyright: ignore[reportArgumentType]

    assert key == "raw/12"
    assert "raw/13" in caplog.text


@pytest.mark.parametrize(
    "storage",
    [
        pytest.param(_LogStorage(), id="no-log"),
        pytest.param(
            _LogStorage(("hjks_outages", "2026-12-12T08:00:00", "raw/12", "pending")),
            id="nothing-processed",
        ),
    ],
)
def test_no_processed_snapshot_is_an_error(storage: _LogStorage) -> None:
    with pytest.raises(NoSnapshotFoundError, match="hjks_outages"):
        newest_processed_raw_object(storage, "bucket", "hjks_outages")  # pyright: ignore[reportArgumentType]
