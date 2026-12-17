"""Basic S3-compatible object operations against Cloudflare R2 (issue #115)."""

from __future__ import annotations

import pytest
from botocore.client import BaseClient

pytestmark = pytest.mark.integration

BODY = b"hello from voltlake r2 poc\n"


def test_put_get_list_delete_round_trip(
    r2_client: BaseClient, bucket_name: str, unique_object_key: str
) -> None:
    r2_client.put_object(
        Bucket=bucket_name, Key=unique_object_key, Body=BODY, ContentType="text/plain"
    )
    try:
        got = r2_client.get_object(Bucket=bucket_name, Key=unique_object_key)[
            "Body"
        ].read()
        assert got == BODY

        keys = [
            obj["Key"]
            for obj in r2_client.list_objects_v2(
                Bucket=bucket_name, Prefix=unique_object_key
            ).get("Contents", [])
        ]
        assert unique_object_key in keys
    finally:
        r2_client.delete_object(Bucket=bucket_name, Key=unique_object_key)

    keys_after_delete = [
        obj["Key"]
        for obj in r2_client.list_objects_v2(
            Bucket=bucket_name, Prefix=unique_object_key
        ).get("Contents", [])
    ]
    assert unique_object_key not in keys_after_delete
