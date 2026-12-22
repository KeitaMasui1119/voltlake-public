"""Unit tests for table_location().

A silver or gold query scans its source table by location. Writing that location
into the module as a literal pins the module to one bucket, so it is derived
from the catalog's warehouse instead: the catalog decides the bucket, and the
environment (dev, prd) is a choice of catalog.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from common.duckdb_utils import iceberg_scan_relation
from common.iceberg.catalog import table_location

ENVIRON = {"AWS_ENDPOINT_URL": "https://account.example.invalid"}

TWO_CATALOGS = """\
catalog:
  scratch_a:
    type: sql
    warehouse: s3://bucket-a
  scratch_b:
    type: sql
    warehouse: s3://bucket-b
"""


@pytest.fixture
def config_path(tmp_path: Path) -> Path:
    path = tmp_path / ".pyiceberg.yaml"
    path.write_text(TWO_CATALOGS, encoding="utf-8")
    return path


def test_location_is_built_from_the_catalog_warehouse(config_path: Path) -> None:
    location = table_location(
        "scratch_a", "bronze", "sample_table", ENVIRON, config_path=config_path
    )

    assert location == "s3://bucket-a/bronze/sample_table"


def test_the_catalog_alone_decides_the_bucket(config_path: Path) -> None:
    in_a = table_location("scratch_a", "silver", "t", ENVIRON, config_path=config_path)
    in_b = table_location("scratch_b", "silver", "t", ENVIRON, config_path=config_path)

    assert (in_a, in_b) == ("s3://bucket-a/silver/t", "s3://bucket-b/silver/t")


def test_location_is_accepted_by_the_scan_relation_guard(config_path: Path) -> None:
    location = table_location(
        "scratch_a", "bronze", "sample_table", ENVIRON, config_path=config_path
    )

    assert iceberg_scan_relation(location).startswith("iceberg_scan(")


def test_unknown_catalog_is_an_error_not_a_guess(config_path: Path) -> None:
    with pytest.raises(ValueError, match="not defined"):
        table_location(
            "no_such_catalog", "bronze", "t", ENVIRON, config_path=config_path
        )


@pytest.mark.parametrize(
    ("namespace", "table"),
    [("bronze/../x", "t"), ("bronze", "t'; DROP"), ("", "t"), ("bronze", "")],
)
def test_namespace_and_table_must_be_plain_names(
    config_path: Path, namespace: str, table: str
) -> None:
    with pytest.raises(ValueError, match="plain"):
        table_location("scratch_a", namespace, table, ENVIRON, config_path=config_path)


REST_CATALOG = """\
catalog:
  scratch_rest:
    type: rest
    bucket: rest-bucket
    uri_env: SCRATCH_URI
    warehouse_env: SCRATCH_WAREHOUSE
    token_env: SCRATCH_TOKEN
"""

BASIN_METADATA = (
    "s3://rest-bucket/__r2_data_catalog/0a1b-2c3d/4e5f-6a7b/metadata/"
    "00003-8c9d.gz.metadata.json"
)


class _FakeTable:
    metadata_location = BASIN_METADATA


class _FakeCatalog:
    def __init__(self) -> None:
        self.loaded: list[str] = []

    def load_table(self, identifier: str) -> _FakeTable:
        self.loaded.append(identifier)
        return _FakeTable()


@pytest.fixture
def rest_config_path(tmp_path: Path) -> Path:
    path = tmp_path / ".pyiceberg.yaml"
    path.write_text(REST_CATALOG, encoding="utf-8")
    return path


def test_a_rest_catalog_location_is_the_metadata_file_the_catalog_names(
    rest_config_path: Path,
) -> None:
    # Basin puts tables under __r2_data_catalog/<uuid>/<uuid>/, so the path
    # cannot be built from names: the catalog is asked instead.
    catalog = _FakeCatalog()

    location = table_location(
        "scratch_rest",
        "bronze",
        "sample_table",
        ENVIRON,
        config_path=rest_config_path,
        catalog_loader=lambda name: catalog,
    )

    assert location == BASIN_METADATA
    assert catalog.loaded == ["bronze.sample_table"]


def test_a_rest_catalog_location_passes_the_scan_relation_guard(
    rest_config_path: Path,
) -> None:
    location = table_location(
        "scratch_rest",
        "bronze",
        "sample_table",
        ENVIRON,
        config_path=rest_config_path,
        catalog_loader=lambda name: _FakeCatalog(),
    )

    assert iceberg_scan_relation(location).startswith("iceberg_scan(")


def test_a_sql_catalog_location_opens_no_catalog(config_path: Path) -> None:
    # Unchanged for SQL: the path is built from names, so the dashboard and a
    # unit test with no catalog DB still work.
    def refuse(name: str) -> _FakeCatalog:
        raise AssertionError(f"catalog {name} was opened")

    location = table_location(
        "scratch_a",
        "bronze",
        "t",
        ENVIRON,
        config_path=config_path,
        catalog_loader=refuse,
    )

    assert location == "s3://bucket-a/bronze/t"


def test_a_rest_catalog_still_refuses_names_that_are_not_plain(
    rest_config_path: Path,
) -> None:
    with pytest.raises(ValueError, match="plain"):
        table_location(
            "scratch_rest",
            "bronze",
            "t'; DROP",
            ENVIRON,
            config_path=rest_config_path,
            catalog_loader=lambda name: _FakeCatalog(),
        )
