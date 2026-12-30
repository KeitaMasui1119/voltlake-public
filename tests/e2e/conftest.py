"""Fixtures for the end-to-end pipeline tests (issue #120).

A moto S3 server runs in-process on a free local port, so the real pipeline
code -- boto3, PyIceberg and DuckDB's httpfs/iceberg -- talks real S3 over
HTTP without any credentials or network beyond DuckDB's one-time extension
download. Nothing here can reach R2: the AWS_* variables are overwritten for
the test, and `isolated_s3` asserts the endpoint is loopback before yielding.
"""

from __future__ import annotations

import itertools
import socket
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta, tzinfo
from pathlib import Path
from types import ModuleType
from urllib.parse import urlparse

import boto3
import pytest
import requests
from moto.server import ThreadedMotoServer
from pyiceberg.catalog import Catalog

from common.iceberg import catalog as catalog_module
from common.iceberg.catalog import get_catalog, provision_table
from common.raw_ingestion_log import append_ingestion_log_entry
from common.repo_paths import ICEBERG_SCHEMA_ROOT
from common.storage_client import ObjectStorageClient
from pipeline.jma.raw_to_bronze_jma_forecast import (
    DEFAULT_TABLE as JMA_BRONZE_TABLE,
)
from pipeline.jma.source_to_raw_jma_forecast import DATASET_NAME as JMA_DATASET

NAMESPACES = ("bronze", "silver", "gold", "metadata")


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@pytest.fixture
def bucket_name() -> str:
    """The dev bucket's name: the catalog's warehouse points at it."""
    return "jp-power-grid-dev"


@pytest.fixture
def catalog_name() -> str:
    return "dlh_dev"


@pytest.fixture
def isolated_s3(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    bucket_name: str,
    catalog_name: str,
) -> Iterator[str]:
    """A moto S3 server holding the dev bucket, with the env pointed at it.

    Also redirects the SQLite catalog into tmp_path, so the repo's real
    local_catalog/dlh_dev.db is never opened. Yields the endpoint URL.
    """
    port = _free_port()
    server = ThreadedMotoServer(ip_address="127.0.0.1", port=port, verbose=False)
    server.start()
    endpoint = f"http://127.0.0.1:{port}"
    try:
        assert urlparse(endpoint).hostname == "127.0.0.1"
        monkeypatch.setenv("AWS_ENDPOINT_URL", endpoint)
        monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
        monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
        monkeypatch.setenv("AWS_REGION", "us-east-1")
        # An entrypoint given no catalog must take the redirected SQLite one,
        # not the default, which is the Basin service.
        monkeypatch.setenv("VOLTLAKE_CATALOG", catalog_name)
        monkeypatch.setattr(catalog_module, "ICEBERG_CATALOG_DIR", tmp_path / "catalog")

        # moto keeps its backend state per process, not per server instance,
        # so a bucket (with its raw manifests and ingestion log) written by an
        # earlier test would still be here. A fresh port isolated only the
        # endpoint. Anything that skips on "already saved" needs this.
        requests.post(f"{endpoint}/moto-api/reset", timeout=10).raise_for_status()

        boto3.client(
            "s3",
            endpoint_url=endpoint,
            aws_access_key_id="testing",
            aws_secret_access_key="testing",  # noqa: S106 - moto accepts any value
            region_name="us-east-1",
        ).create_bucket(Bucket=bucket_name)
        yield endpoint
    finally:
        server.stop()


@pytest.fixture
def advance_clock_of(monkeypatch: pytest.MonkeyPatch):
    """Make ``datetime.now()`` in a module move on by a minute per call.

    A raw key carries ``ingested_at`` to the second, so two runs of a test within
    one second would save to the same key and the second would look processed.
    """
    minutes = itertools.count()

    class _Clock(datetime):
        @classmethod
        def now(cls, tz: tzinfo | None = None) -> datetime:
            start = datetime(2027, 1, 3, 1, 10, tzinfo=UTC)
            return (start + timedelta(minutes=next(minutes))).astimezone(tz)

    def _advance(module: ModuleType) -> None:
        monkeypatch.setattr(module, "datetime", _Clock)

    return _advance


@pytest.fixture
def provisioned_catalog(isolated_s3: str, catalog_name: str) -> Catalog:
    """The catalog on the isolated store, with the tables the orchestrator
    expects to exist already (bronze and the run log). Silver and gold are
    created by their own writers."""
    catalog = get_catalog(catalog_name)
    for namespace in NAMESPACES:
        catalog.create_namespace_if_not_exists(namespace)
    provision_table(
        catalog,
        "bronze.jepx_spot_price",
        str(ICEBERG_SCHEMA_ROOT / "bronze" / "jepx_spot_price" / "jepx_spot_price.csv"),
    )
    provision_table(
        catalog,
        "metadata.pipeline_run_log",
        str(ICEBERG_SCHEMA_ROOT / "metadata" / "pipeline_run_log.csv"),
    )
    return catalog


FIXTURE_DIR = Path(__file__).resolve().parents[1] / "fixtures" / "jma_forecast"
SNAPSHOTS = (
    ("130000_0500.json", datetime(2026, 10, 30, 23, 26, 48, tzinfo=UTC)),
    ("130000_1700.json", datetime(2026, 10, 31, 15, 54, 9, tzinfo=UTC)),
)


def _object_key(ingested_at: datetime) -> str:
    ts = ingested_at.strftime("%Y%m%dT%H%M%S")
    return f"raw/jma/forecast/office=130000/ingested_at={ts}/forecast.json"


# --- JMA forecast: two real Tokyo snapshots, as the scraper saves them ---


@pytest.fixture
def jma_catalog(provisioned_catalog: Catalog) -> Catalog:
    provision_table(
        provisioned_catalog,
        JMA_BRONZE_TABLE,
        str(ICEBERG_SCHEMA_ROOT / "bronze" / "jma_forecast" / "jma_forecast.csv"),
    )
    return provisioned_catalog


@pytest.fixture
def raw_snapshots(jma_catalog: Catalog, bucket_name: str) -> list[str]:
    """Upload both snapshots and log them the way the scraper does."""
    client = ObjectStorageClient()
    keys = []
    for name, ingested_at in SNAPSHOTS:
        key = _object_key(ingested_at)
        body = (FIXTURE_DIR / name).read_bytes()
        client.upload_bytes(
            bucket_name=bucket_name,
            object_name=key,
            body=body,
            content_type="application/json",
        )
        append_ingestion_log_entry(
            client,
            bucket_name,
            dataset=JMA_DATASET,
            ingested_at=ingested_at,
            file_hash=name,
            file_path=key,
            content_length=len(body),
            execution_id="scrape",
            snapshot_date=ingested_at.date().isoformat(),
            scope_prefix="raw/jma/forecast/office=130000/",
        )
        keys.append(key)
    return keys
