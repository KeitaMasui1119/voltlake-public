"""ObjectStorageClient's conditional write: the building block of the log's lock.

R2 evaluates If-Match / If-None-Match atomically with the write
(docs/design/ingestion-log-conditional-write.md); moto answers the same 412,
so these run without the network. The real-R2 check is the integration test
tests/object_storage_network_verification/test_r2_conditional_put.py.
"""

from __future__ import annotations

from collections.abc import Iterator

import boto3
import pytest
from botocore.exceptions import ClientError
from botocore.stub import Stubber
from moto import mock_aws

from common.storage_client import (
    ObjectStorageClient,
    ObjectStorageConfig,
    PreconditionFailedError,
)

BUCKET = "conditional-put-bucket"
KEY = "metadata/raw_ingestion_log.parquet"


def _config() -> ObjectStorageConfig:
    return ObjectStorageConfig(
        endpoint_url="http://localhost:9000",
        access_key="key",
        secret_key="secret",  # noqa: S106 - stub credentials, never sent
    )


@pytest.fixture
def client() -> Iterator[ObjectStorageClient]:
    with mock_aws():
        s3 = boto3.client("s3", region_name="us-east-1")
        s3.create_bucket(Bucket=BUCKET)
        yield ObjectStorageClient(config=_config(), s3_client=s3)


def test_get_with_etag_returns_none_for_a_missing_key(
    client: ObjectStorageClient,
) -> None:
    assert client.get_object_with_etag_or_none(BUCKET, KEY) is None


def test_create_only_write_succeeds_when_the_key_is_absent(
    client: ObjectStorageClient,
) -> None:
    client.put_object_if_unchanged(BUCKET, KEY, b"first", etag=None)

    found = client.get_object_with_etag_or_none(BUCKET, KEY)
    assert found is not None
    assert found[0] == b"first"


def test_create_only_write_fails_when_someone_created_the_key_first(
    client: ObjectStorageClient,
) -> None:
    client.put_object_if_unchanged(BUCKET, KEY, b"theirs", etag=None)

    with pytest.raises(PreconditionFailedError):
        client.put_object_if_unchanged(BUCKET, KEY, b"mine", etag=None)

    found = client.get_object_with_etag_or_none(BUCKET, KEY)
    assert found is not None
    assert found[0] == b"theirs"


def test_write_with_the_current_etag_succeeds(client: ObjectStorageClient) -> None:
    client.put_object_if_unchanged(BUCKET, KEY, b"v1", etag=None)
    found = client.get_object_with_etag_or_none(BUCKET, KEY)
    assert found is not None

    client.put_object_if_unchanged(BUCKET, KEY, b"v2", etag=found[1])

    updated = client.get_object_with_etag_or_none(BUCKET, KEY)
    assert updated is not None
    assert updated[0] == b"v2"


def test_write_with_a_stale_etag_fails_and_keeps_the_newer_object(
    client: ObjectStorageClient,
) -> None:
    client.put_object_if_unchanged(BUCKET, KEY, b"v1", etag=None)
    found = client.get_object_with_etag_or_none(BUCKET, KEY)
    assert found is not None
    stale_etag = found[1]
    client.put_object_if_unchanged(BUCKET, KEY, b"v2-other-writer", etag=stale_etag)

    with pytest.raises(PreconditionFailedError):
        client.put_object_if_unchanged(BUCKET, KEY, b"v2-mine", etag=stale_etag)

    current = client.get_object_with_etag_or_none(BUCKET, KEY)
    assert current is not None
    assert current[0] == b"v2-other-writer"


def test_conditional_request_conflict_counts_as_a_lost_race() -> None:
    """409 ConditionalRequestConflict: another conditional write was in flight."""
    client = ObjectStorageClient(config=_config())
    with Stubber(client.s3) as stub:
        stub.add_client_error(
            "put_object",
            service_error_code="ConditionalRequestConflict",
            http_status_code=409,
        )
        with pytest.raises(PreconditionFailedError):
            client.put_object_if_unchanged(BUCKET, KEY, b"x", etag='"abc"')


def test_other_write_failures_are_not_swallowed() -> None:
    client = ObjectStorageClient(config=_config())
    with Stubber(client.s3) as stub:
        stub.add_client_error(
            "put_object", service_error_code="AccessDenied", http_status_code=403
        )
        with pytest.raises(ClientError):
            client.put_object_if_unchanged(BUCKET, KEY, b"x", etag='"abc"')


def test_conditional_write_returns_the_etag_a_read_would_give(
    client: ObjectStorageClient,
) -> None:
    returned = client.put_object_if_unchanged(BUCKET, KEY, b"v1", etag=None)

    found = client.get_object_with_etag_or_none(BUCKET, KEY)
    assert found is not None
    assert returned == found[1]
    client.put_object_if_unchanged(BUCKET, KEY, b"v2", etag=returned)


def test_get_etag_without_downloading(client: ObjectStorageClient) -> None:
    assert client.get_etag_or_none(BUCKET, KEY) is None
    returned = client.put_object_if_unchanged(BUCKET, KEY, b"v1", etag=None)

    assert client.get_etag_or_none(BUCKET, KEY) == returned
