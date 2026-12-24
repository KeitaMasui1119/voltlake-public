"""The ingestion log's optimistic lock: a concurrent writer's row is never lost.

Every writer reads the one shared parquet, changes it and writes it back. Two
writers overlapping used to mean the later upload silently erased the
earlier one's row. Now each write is conditional on the ETag it read, and a
writer that lost the race reads again and redoes its change
(docs/design/ingestion-log-conditional-write.md, issue #210).

The race is staged deterministically: ``RacingClient`` lets another writer
commit right after our read, before our write -- exactly the window the old
code lost rows in.
"""

from __future__ import annotations

import hashlib
import itertools
import json
from collections.abc import Callable, Iterator
from datetime import UTC, datetime

import boto3
import polars as pl
import pytest
from moto import mock_aws

from common.raw_ingestion_log import (
    DEFAULT_INGESTION_LOG_KEY,
    IngestionLogConflictError,
    append_ingestion_log_entry,
    load_ingestion_log,
    mark_raw_objects_processed,
    update_ingestion_log,
)
from common.storage_client import ObjectStorageClient, ObjectStorageConfig
from pipeline.jma.jma_raw_reconcile import reconcile_jma_raw_log

BUCKET = "ingestion-log-bucket"
INGESTED_AT = datetime(2026, 11, 29, 3, 0, 0, tzinfo=UTC)


class RacingClient(ObjectStorageClient):
    """Runs ``interloper`` right after each of the first ``races`` log reads.

    The interloper writes through a plain client, so its write lands between
    our read and our conditional write, as a concurrent process's would.
    """

    def __init__(
        self, s3: object, interloper: Callable[[], object], races: int
    ) -> None:
        super().__init__(config=_config(), s3_client=s3)  # type: ignore[arg-type]
        self._interloper = interloper
        self._races_left = races
        self.log_reads = 0

    def get_object_with_etag_or_none(
        self, bucket_name: str, object_name: str
    ) -> tuple[bytes, str] | None:
        found = super().get_object_with_etag_or_none(bucket_name, object_name)
        if object_name == DEFAULT_INGESTION_LOG_KEY:
            self.log_reads += 1
            if self._races_left > 0:
                self._races_left -= 1
                self._interloper()
        return found


def _config() -> ObjectStorageConfig:
    return ObjectStorageConfig(
        endpoint_url="http://localhost:9000",
        access_key="key",
        secret_key="secret",  # noqa: S106 - stub credentials, never sent
    )


@pytest.fixture
def s3() -> Iterator[object]:
    with mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        client.create_bucket(Bucket=BUCKET)
        yield client


@pytest.fixture
def plain(s3: object) -> ObjectStorageClient:
    return ObjectStorageClient(config=_config(), s3_client=s3)  # type: ignore[arg-type]


def _append(client: ObjectStorageClient, dataset: str, path: str) -> None:
    append_ingestion_log_entry(
        client,
        BUCKET,
        dataset=dataset,
        ingested_at=INGESTED_AT,
        file_hash=f"hash-{path}",
        file_path=path,
        content_length=1,
        execution_id="run",
        snapshot_date="2026-11-28",
    )


def _paths(client: ObjectStorageClient) -> list[str]:
    log = load_ingestion_log(client, BUCKET)
    return sorted(log.get_column("file_path").to_list())


def test_append_keeps_a_row_another_writer_appended_meanwhile(
    s3: object, plain: ObjectStorageClient
) -> None:
    _append(plain, "occto_unit_generation_actuals", "raw/occto/seed.csv")
    racing = RacingClient(
        s3,
        lambda: _append(plain, "power_usage_chubu", "raw/power_usage/theirs.csv"),
        races=1,
    )

    _append(racing, "area_supply_demand_tokyo", "raw/area/mine.csv")

    assert _paths(plain) == [
        "raw/area/mine.csv",
        "raw/occto/seed.csv",
        "raw/power_usage/theirs.csv",
    ]
    assert racing.log_reads == 2  # lost the first race, won on the re-read


def test_two_writers_creating_the_log_both_keep_their_rows(
    s3: object, plain: ObjectStorageClient
) -> None:
    racing = RacingClient(
        s3, lambda: _append(plain, "jepx_spot_price", "raw/jepx/theirs.csv"), races=1
    )

    _append(racing, "jma_forecast", "raw/jma/mine.json")

    assert _paths(plain) == ["raw/jepx/theirs.csv", "raw/jma/mine.json"]


def test_mark_processed_keeps_a_row_appended_meanwhile(
    s3: object, plain: ObjectStorageClient
) -> None:
    _append(plain, "occto_unit_generation_actuals", "raw/occto/a.csv")
    racing = RacingClient(
        s3, lambda: _append(plain, "jma_forecast", "raw/jma/new.json"), races=1
    )

    marked = mark_raw_objects_processed(racing, BUCKET, ["raw/occto/a.csv"])

    assert marked == 1
    log = load_ingestion_log(plain, BUCKET)
    status = dict(
        zip(log["file_path"].to_list(), log["bronze_status"].to_list(), strict=True)
    )
    assert status == {"raw/occto/a.csv": "processed", "raw/jma/new.json": "pending"}


def test_gives_up_with_an_error_after_max_attempts_and_overwrites_nothing(
    s3: object, plain: ObjectStorageClient
) -> None:
    counter = iter(range(100))
    racing = RacingClient(
        s3,
        lambda: _append(plain, "jma_forecast", f"raw/jma/{next(counter)}.json"),
        races=100,
    )
    sleeps: list[float] = []

    with pytest.raises(IngestionLogConflictError):
        update_ingestion_log(
            racing,
            BUCKET,
            lambda log: log.with_columns(pl.lit("ours").alias("bronze_status")),
            max_attempts=3,
            sleep=sleeps.append,
        )

    assert racing.log_reads == 3
    assert len(sleeps) == 2  # no sleep after the last attempt
    assert _paths(plain) == ["raw/jma/0.json", "raw/jma/1.json", "raw/jma/2.json"]
    assert "ours" not in load_ingestion_log(plain, BUCKET)["bronze_status"].to_list()


def test_backoff_grows_between_attempts(s3: object, plain: ObjectStorageClient) -> None:
    counter = iter(range(100))
    racing = RacingClient(
        s3,
        lambda: _append(plain, "jma_forecast", f"raw/jma/{next(counter)}.json"),
        races=4,
    )
    sleeps: list[float] = []

    update_ingestion_log(
        racing, BUCKET, lambda log: log, max_attempts=5, sleep=sleeps.append
    )

    assert len(sleeps) == 4
    assert all(later > earlier for earlier, later in itertools.pairwise(sleeps))


def test_transform_returning_none_writes_nothing(plain: ObjectStorageClient) -> None:
    written = update_ingestion_log(plain, BUCKET, lambda log: None)

    assert written is None
    assert plain.get_object_with_etag_or_none(BUCKET, DEFAULT_INGESTION_LOG_KEY) is None


def test_transform_receives_a_typed_empty_log_when_none_exists(
    plain: ObjectStorageClient,
) -> None:
    seen: list[pl.DataFrame] = []

    def transform(log: pl.DataFrame) -> None:
        seen.append(log)

    update_ingestion_log(plain, BUCKET, transform)

    assert seen[0].is_empty()
    assert "file_path" in seen[0].columns


def _worker_snapshot(client: ObjectStorageClient, office: str, stamp: str) -> str:
    """A JMA snapshot saved the way the Worker saves it: body plus metadata."""
    key = f"raw/jma/forecast/office={office}/ingested_at={stamp}/forecast.json"
    body = b"[]"
    client.upload_bytes(bucket_name=BUCKET, object_name=key, body=body)
    client.upload_bytes(
        bucket_name=BUCKET,
        object_name=key.replace("forecast.json", "metadata.json"),
        body=json.dumps(
            {
                "source_url": f"https://example.invalid/{office}.json",
                "ingested_at": "2026-11-29T08:00:00+00:00",
                "sha256": hashlib.sha256(body).hexdigest(),
                "content_length": len(body),
            }
        ).encode(),
    )
    return key


def test_reconcile_does_not_duplicate_a_row_another_reconcile_added_meanwhile(
    s3: object, plain: ObjectStorageClient
) -> None:
    key = _worker_snapshot(plain, "130000", "20261129T080000")
    racing = RacingClient(s3, lambda: reconcile_jma_raw_log(plain, BUCKET), races=1)

    added = reconcile_jma_raw_log(racing, BUCKET)

    assert added == 0  # the other reconcile got there first
    assert _paths(plain) == [key]
