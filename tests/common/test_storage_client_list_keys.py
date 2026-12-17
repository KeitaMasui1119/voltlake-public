"""ObjectStorageClient.list_keys(): every key under a prefix, across pages.

list_files() makes one list_objects_v2 call, so it stops at 1,000 keys and
logs every key it returns. The dev bucket holds ~9,500 objects, so finding the
newest Iceberg metadata across it needs the paginated, quiet variant.
"""

from __future__ import annotations

from botocore.stub import Stubber

from common.storage_client import ObjectStorageClient, ObjectStorageConfig


def test_list_keys_follows_continuation_tokens() -> None:
    client = ObjectStorageClient(
        config=ObjectStorageConfig(
            endpoint_url="http://localhost:9000",
            access_key="key",
            secret_key="secret",  # noqa: S106 - stub credentials, never sent
        )
    )
    with Stubber(client.s3) as stub:
        stub.add_response(
            "list_objects_v2",
            {
                "Contents": [{"Key": "silver/a/metadata/00001-x.metadata.json"}],
                "IsTruncated": True,
                "NextContinuationToken": "page-2",
            },
            {"Bucket": "bucket", "Prefix": "silver/"},
        )
        stub.add_response(
            "list_objects_v2",
            {
                "Contents": [{"Key": "silver/b/metadata/00002-y.metadata.json"}],
                "IsTruncated": False,
            },
            {"Bucket": "bucket", "Prefix": "silver/", "ContinuationToken": "page-2"},
        )

        keys = client.list_keys("bucket", "silver/")

    assert keys == [
        "silver/a/metadata/00001-x.metadata.json",
        "silver/b/metadata/00002-y.metadata.json",
    ]
