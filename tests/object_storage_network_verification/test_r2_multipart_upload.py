"""Multipart upload behavior against Cloudflare R2 (issue #115).

Uses a synthetic file rather than a real dataset export so the test is
reproducible without any external file dependency. The multipart threshold
and chunk size are forced low so a ~12 MiB file still exercises multiple
parts, without paying the cost of a real multi-hundred-MB backfill file.
"""

from __future__ import annotations

import hashlib
import os
from pathlib import Path

import pytest
from boto3.s3.transfer import TransferConfig
from botocore.client import BaseClient

pytestmark = pytest.mark.integration

MULTIPART_THRESHOLD = 5 * 1024 * 1024
MULTIPART_CHUNKSIZE = 5 * 1024 * 1024
FILE_SIZE = 12 * 1024 * 1024  # forces 3 parts at a 5 MiB chunk size


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


@pytest.fixture
def synthetic_large_file(tmp_path: Path) -> Path:
    path = tmp_path / "multipart-source.bin"
    with path.open("wb") as f:
        f.write(os.urandom(FILE_SIZE))
    return path


def test_multipart_upload_round_trip(
    r2_client: BaseClient,
    bucket_name: str,
    unique_object_key: str,
    synthetic_large_file: Path,
    tmp_path: Path,
) -> None:
    transfer_config = TransferConfig(
        multipart_threshold=MULTIPART_THRESHOLD,
        multipart_chunksize=MULTIPART_CHUNKSIZE,
    )

    r2_client.upload_file(
        str(synthetic_large_file),
        bucket_name,
        unique_object_key,
        Config=transfer_config,
    )
    try:
        head = r2_client.head_object(Bucket=bucket_name, Key=unique_object_key)
        assert head["ContentLength"] == FILE_SIZE

        downloaded_path = tmp_path / "downloaded.bin"
        r2_client.download_file(bucket_name, unique_object_key, str(downloaded_path))
        assert _sha256(downloaded_path) == _sha256(synthetic_large_file)
    finally:
        r2_client.delete_object(Bucket=bucket_name, Key=unique_object_key)
