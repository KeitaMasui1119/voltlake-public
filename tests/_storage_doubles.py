"""Single-writer stand-ins for ObjectStorageClient's conditional log I/O.

The ingestion log is written with put_object_if_unchanged() and read with
get_object_with_etag_or_none() (docs/design/ingestion-log-conditional-write.md).
Tests that are not about the race keep their plain get_object_or_none /
upload_bytes doubles and route the conditional pair through them, so their
existing assertions on upload_bytes still see every log write. The race itself
is tested against moto in tests/common/test_raw_ingestion_log_conditional_write.py.
"""

from __future__ import annotations

import hashlib
from unittest.mock import MagicMock


def _etag(body: bytes) -> str:
    return hashlib.md5(body, usedforsecurity=False).hexdigest()


class SingleWriterConditionalPut:
    """Mixin for an in-memory fake that defines get_object_or_none / upload_bytes.

    With one writer the ETag is never contested, so the condition always holds.
    """

    def get_object_with_etag_or_none(
        self, bucket_name: str, object_name: str
    ) -> tuple[bytes, str] | None:
        body = self.get_object_or_none(bucket_name, object_name)  # type: ignore[attr-defined]
        return None if body is None else (body, _etag(body))

    def put_object_if_unchanged(
        self,
        bucket_name: str,
        object_name: str,
        body: bytes,
        *,
        etag: str | None,
        content_type: str | None = None,
    ) -> str:
        self.upload_bytes(  # type: ignore[attr-defined]
            bucket_name=bucket_name,
            object_name=object_name,
            body=body,
            content_type=content_type or "",
        )
        return _etag(body)


def route_conditional_io(client: MagicMock) -> MagicMock:
    """Make a MagicMock client answer the conditional pair via its plain methods."""

    def get_with_etag(bucket_name: str, object_name: str) -> tuple[bytes, str] | None:
        body = client.get_object_or_none(bucket_name, object_name)
        return None if body is None else (body, _etag(body))

    def put_if_unchanged(
        bucket_name: str,
        object_name: str,
        body: bytes,
        *,
        etag: str | None,
        content_type: str | None = None,
    ) -> str:
        client.upload_bytes(
            bucket_name=bucket_name,
            object_name=object_name,
            body=body,
            content_type=content_type,
        )
        return _etag(body)

    client.get_object_with_etag_or_none.side_effect = get_with_etag
    client.put_object_if_unchanged.side_effect = put_if_unchanged
    return client
