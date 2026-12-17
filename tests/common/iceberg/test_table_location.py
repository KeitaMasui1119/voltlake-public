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
