"""Region handling against R2, per layer (issue #115, item 2).

storage_client.py, duckdb_utils.py and profiles.yml all default AWS_REGION to
"us-east-1" -- a RustFS-era value -- and .pyiceberg.yaml hardcodes the same
under s3.region. Cloudflare's S3 API docs say the R2 region is "auto", but
also that an empty value or "us-east-1" aliases to "auto" for tools that
cannot be told to omit or override the region.

Each layer the issue names gets its own check against a live R2 bucket, using
the real production code path rather than an ad-hoc client:

- storage_client.py -> ObjectStorageConfig.from_env() + ObjectStorageClient
- duckdb_utils.py   -> create_duckdb_connection()
- .pyiceberg.yaml   -> a catalog built with the same s3.region property

profiles.yml is not covered: the dbt project has no models, so there is no
way to execute it. Its s3_region reads the same AWS_REGION variable as
duckdb_utils.py and resolves through the same DuckDB S3 settings, so the
DuckDB result carries over.

The assertions are on the round trip, not on the value of the hardcoded
fallback, so changing that default to "auto" later cannot break these tests
for reasons unrelated to R2.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import TYPE_CHECKING

import pytest
from botocore.client import BaseClient
from pyiceberg.catalog import Catalog

from common.duckdb_utils import create_duckdb_connection
from common.storage_client import ObjectStorageClient, ObjectStorageConfig

if TYPE_CHECKING:
    from tests.object_storage_network_verification.conftest import WrittenTable

pytestmark = pytest.mark.integration

BODY = b"region config check\n"
CSV_BODY = b"id,label\n1,alpha\n2,beta\n"

# Every region value the current code can hand to R2: the hardcoded fallback
# when AWS_REGION is unset, the value R2 reports for itself, and that same
# fallback set explicitly.
AWS_REGION_VALUES = [
    pytest.param(None, id="unset-uses-hardcoded-fallback"),
    pytest.param("auto", id="auto-the-region-r2-reports"),
    pytest.param("us-east-1", id="us-east-1-aliased-by-r2"),
]


@pytest.mark.parametrize("region_env", AWS_REGION_VALUES)
def test_storage_client_round_trips_for_every_region_value(
    r2_credentials_as_aws_env: None,
    monkeypatch: pytest.MonkeyPatch,
    bucket_name: str,
    unique_object_key: str,
    region_env: str | None,
) -> None:
    if region_env is not None:
        monkeypatch.setenv("AWS_REGION", region_env)

    config = ObjectStorageConfig.from_env()
    if region_env is not None:
        assert config.region == region_env

    client = ObjectStorageClient(config=config)
    client.upload_bytes(bucket_name, unique_object_key, BODY, content_type="text/plain")
    try:
        assert client.get_object(bucket_name, unique_object_key) == BODY
    finally:
        client.delete_file(bucket_name, unique_object_key)


@pytest.mark.parametrize("region_env", AWS_REGION_VALUES)
def test_duckdb_helper_reads_from_r2_for_every_region_value(
    r2_credentials_as_aws_env: None,
    monkeypatch: pytest.MonkeyPatch,
    r2_client: BaseClient,
    bucket_name: str,
    unique_object_key: str,
    region_env: str | None,
) -> None:
    """The production DuckDB helper works against R2 unmodified.

    create_duckdb_connection() pins s3_url_style='path' for RustFS. R2 serves
    path-style requests too, so no change is needed for the region check to
    reach the object.
    """
    if region_env is not None:
        monkeypatch.setenv("AWS_REGION", region_env)

    r2_client.put_object(Bucket=bucket_name, Key=unique_object_key, Body=CSV_BODY)
    try:
        conn = create_duckdb_connection()
        try:
            rows = conn.execute(
                "SELECT id, label FROM read_csv(?) ORDER BY id;",
                [f"s3://{bucket_name}/{unique_object_key}"],
            ).fetchall()
        finally:
            conn.close()
    finally:
        r2_client.delete_object(Bucket=bucket_name, Key=unique_object_key)

    assert rows == [(1, "alpha"), (2, "beta")]


@pytest.mark.parametrize("region", ["auto", "us-east-1"])
def test_pyiceberg_catalog_works_for_every_region_value(
    r2_catalog_factory: Callable[..., Catalog],
    r2_table_factory: Callable[[Catalog], WrittenTable],
    region: str,
) -> None:
    """.pyiceberg.yaml carries s3.region: us-east-1; both values must work."""
    catalog = r2_catalog_factory(**{"s3.region": region})
    written = r2_table_factory(catalog)

    result = written.table.scan().to_arrow().to_pylist()
    assert sorted(result, key=lambda row: int(row["id"])) == written.rows
