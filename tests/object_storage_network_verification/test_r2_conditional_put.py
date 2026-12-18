"""R2 honours the conditional writes the ingestion log's lock relies on (#210).

moto answers 412 the same way, so the unit tests cover the logic; this checks
the real store does, against the verification bucket, every night.
"""

from __future__ import annotations

from datetime import UTC, datetime

import pytest
from botocore.client import BaseClient

from common.raw_ingestion_log import append_ingestion_log_entry, load_ingestion_log
from common.storage_client import (
    ObjectStorageClient,
    ObjectStorageConfig,
    PreconditionFailedError,
)

pytestmark = pytest.mark.integration


def _client(r2_client: BaseClient) -> ObjectStorageClient:
    config = ObjectStorageConfig(
        endpoint_url=r2_client.meta.endpoint_url,
        access_key="unused",
        secret_key="unused",  # noqa: S106 - the boto3 client below carries the real ones
    )
    return ObjectStorageClient(config=config, s3_client=r2_client)


def test_r2_rejects_a_stale_etag_and_a_second_create(
    r2_client: BaseClient, bucket_name: str, unique_object_key: str
) -> None:
    client = _client(r2_client)
    try:
        client.put_object_if_unchanged(bucket_name, unique_object_key, b"v1", etag=None)
        with pytest.raises(PreconditionFailedError):
            client.put_object_if_unchanged(
                bucket_name, unique_object_key, b"again", etag=None
            )

        found = client.get_object_with_etag_or_none(bucket_name, unique_object_key)
        assert found is not None
        body, etag = found
        assert body == b"v1"

        written = client.put_object_if_unchanged(
            bucket_name, unique_object_key, b"v2", etag=etag
        )
        with pytest.raises(PreconditionFailedError):
            client.put_object_if_unchanged(
                bucket_name, unique_object_key, b"stale", etag=etag
            )

        latest = client.get_object_with_etag_or_none(bucket_name, unique_object_key)
        assert latest is not None
        assert latest[0] == b"v2"
        # The catalog backup chains on the ETag the write returns, without a
        # read in between, so R2 must return the same one a read gives.
        assert written == latest[1]
        assert client.get_etag_or_none(bucket_name, unique_object_key) == written
    finally:
        r2_client.delete_object(Bucket=bucket_name, Key=unique_object_key)


def test_ingestion_log_appends_round_trip_on_r2(
    r2_client: BaseClient, bucket_name: str, unique_object_key: str
) -> None:
    client = _client(r2_client)
    log_key = f"{unique_object_key}.parquet"
    try:
        for name in ("first", "second"):
            append_ingestion_log_entry(
                client,
                bucket_name,
                dataset="integration_check",
                ingested_at=datetime(2026, 11, 29, tzinfo=UTC),
                file_hash=name,
                file_path=f"raw/integration_check/{name}.csv",
                content_length=1,
                execution_id="integration",
                snapshot_date="2026-11-29",
                log_key=log_key,
            )

        log = load_ingestion_log(client, bucket_name, log_key=log_key)
        assert log["file_hash"].to_list() == ["first", "second"]
        assert log["is_latest"].to_list() == [False, True]
    finally:
        r2_client.delete_object(Bucket=bucket_name, Key=log_key)
