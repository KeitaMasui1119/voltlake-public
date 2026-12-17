"""Shared fixtures for R2 network verification (issue #115).

These tests hit the real Cloudflare R2 endpoint over the network, so they are
marked `integration` and are skipped outright when the R2_* credentials are
not present in the environment (see .env.example / README for setup).
"""

from __future__ import annotations

import os
import uuid
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import NamedTuple

import boto3
import pyarrow as pa
import pytest
from botocore.client import BaseClient
from botocore.config import Config
from pyiceberg.catalog import Catalog
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.schema import Schema
from pyiceberg.table import Table
from pyiceberg.types import LongType, NestedField, StringType

BUCKET = "jp-power-grid-r2-poc"

REQUIRED_ENV_VARS = (
    "R2_ENDPOINT_URL",
    "R2_ACCESS_KEY_ID",
    "R2_SECRET_ACCESS_KEY",
)

SAMPLE_SCHEMA = Schema(
    NestedField(field_id=1, name="id", field_type=LongType(), required=True),
    NestedField(field_id=2, name="label", field_type=StringType(), required=True),
)
SAMPLE_ROWS: list[dict[str, int | str]] = [
    {"id": 1, "label": "alpha"},
    {"id": 2, "label": "beta"},
    {"id": 3, "label": "gamma"},
]


def _missing_env_vars() -> list[str]:
    return [name for name in REQUIRED_ENV_VARS if not os.environ.get(name, "").strip()]


def _boto3_client() -> BaseClient:
    return boto3.client(
        "s3",
        endpoint_url=os.environ["R2_ENDPOINT_URL"].strip(),
        aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"].strip(),
        aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"].strip(),
        region_name=os.environ.get("R2_REGION", "auto").strip(),
        config=Config(signature_version="s3v4"),
    )


def _delete_prefix(prefix: str) -> None:
    """Delete every object under a prefix in the POC bucket."""
    client = _boto3_client()
    paginator = client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=BUCKET, Prefix=prefix):
        keys = [{"Key": obj["Key"]} for obj in page.get("Contents", [])]
        if keys:
            client.delete_objects(Bucket=BUCKET, Delete={"Objects": keys})


@pytest.fixture
def bucket_name() -> str:
    return BUCKET


@pytest.fixture
def r2_client() -> Iterator[BaseClient]:
    missing = _missing_env_vars()
    if missing:
        pytest.skip(f"R2 credentials not set: {', '.join(missing)}")

    yield _boto3_client()


@pytest.fixture
def r2_credentials_as_aws_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Point the production AWS_* variables at R2 using the R2_* credentials.

    Lets a test drive real pipeline code (ObjectStorageConfig.from_env(),
    create_duckdb_connection()) against R2 instead of an ad-hoc client.
    AWS_REGION is removed so the caller decides whether to exercise the
    hardcoded fallback or set a value explicitly.
    """
    missing = _missing_env_vars()
    if missing:
        pytest.skip(f"R2 credentials not set: {', '.join(missing)}")

    monkeypatch.setenv("AWS_ENDPOINT_URL", os.environ["R2_ENDPOINT_URL"].strip())
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", os.environ["R2_ACCESS_KEY_ID"].strip())
    monkeypatch.setenv(
        "AWS_SECRET_ACCESS_KEY", os.environ["R2_SECRET_ACCESS_KEY"].strip()
    )
    monkeypatch.delenv("AWS_REGION", raising=False)


@pytest.fixture
def unique_object_key() -> str:
    """A collision-free key so concurrent runs share the POC bucket safely."""
    return f"smoke-test/{uuid.uuid4().hex}.bin"


@pytest.fixture
def r2_catalog_factory(tmp_path: Path) -> Callable[..., Catalog]:
    """Build SQLite-backed PyIceberg catalogs warehoused on R2.

    Accepts property overrides so a test can vary one setting (s3.region,
    addressing style) while holding the rest fixed.

    s3.force-virtual-addressing is set because it is the addressing property
    pyiceberg 0.11.1 actually reads (.pyiceberg.yaml still carries the older
    s3.path-style-access key, which this version ignores). It is not a
    requirement of R2: issue #115's "アドレッシング方式" item was checked and
    R2 serves both path-style and virtual-hosted requests.
    """
    missing = _missing_env_vars()
    if missing:
        pytest.skip(f"R2 credentials not set: {', '.join(missing)}")

    def _make(**overrides: str) -> Catalog:
        properties = {
            "s3.endpoint": os.environ["R2_ENDPOINT_URL"].strip(),
            "s3.access-key-id": os.environ["R2_ACCESS_KEY_ID"].strip(),
            "s3.secret-access-key": os.environ["R2_SECRET_ACCESS_KEY"].strip(),
            "s3.region": os.environ.get("R2_REGION", "auto").strip(),
            "s3.force-virtual-addressing": "true",
            **overrides,
        }
        return SqlCatalog(
            "r2_poc",
            uri=f"sqlite:///{tmp_path / f'{uuid.uuid4().hex}.db'}",
            warehouse=f"s3://{BUCKET}",
            **properties,
        )

    return _make


@pytest.fixture
def r2_iceberg_catalog(r2_catalog_factory: Callable[..., Catalog]) -> Catalog:
    return r2_catalog_factory()


class WrittenTable(NamedTuple):
    catalog: Catalog
    table: Table
    identifier: str
    rows: list[dict[str, int | str]]


@pytest.fixture
def r2_table_factory() -> Iterator[Callable[[Catalog], WrittenTable]]:
    """Create sample tables on R2, dropping every one of them afterwards."""
    created: list[tuple[Catalog, str, str]] = []

    def _make(catalog: Catalog) -> WrittenTable:
        namespace = f"poc_{uuid.uuid4().hex[:8]}"
        identifier = f"{namespace}.r2_smoke"

        catalog.create_namespace_if_not_exists(namespace)
        table = catalog.create_table(identifier, schema=SAMPLE_SCHEMA)
        table.append(pa.Table.from_pylist(SAMPLE_ROWS, schema=SAMPLE_SCHEMA.as_arrow()))
        created.append((catalog, identifier, namespace))

        return WrittenTable(
            catalog=catalog, table=table, identifier=identifier, rows=SAMPLE_ROWS
        )

    try:
        yield _make
    finally:
        for catalog, identifier, namespace in created:
            catalog.purge_table(identifier)
            catalog.drop_namespace(namespace)
            # purge_table() removes data and metadata files but leaves the
            # zero-byte directory markers PyArrow creates, so repeated runs
            # accumulate empty prefixes in the shared POC bucket.
            _delete_prefix(f"{namespace}/")


@pytest.fixture
def r2_iceberg_table(
    r2_iceberg_catalog: Catalog,
    r2_table_factory: Callable[[Catalog], WrittenTable],
) -> WrittenTable:
    return r2_table_factory(r2_iceberg_catalog)
