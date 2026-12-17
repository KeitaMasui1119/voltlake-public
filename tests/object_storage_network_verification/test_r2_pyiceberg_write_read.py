"""PyIceberg write/read against an R2-warehoused table (issue #115).

Exercises the same catalog.create_table() -> table.append() -> table.scan()
path the silver/gold writers use (common/iceberg_window_write.py), but against an
ephemeral namespace so it never touches the real dlh_dev catalog.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

if TYPE_CHECKING:
    from tests.object_storage_network_verification.conftest import WrittenTable

pytestmark = pytest.mark.integration


def test_pyiceberg_append_and_scan_round_trip(r2_iceberg_table: WrittenTable) -> None:
    result = r2_iceberg_table.table.scan().to_arrow().to_pylist()
    assert sorted(result, key=lambda row: row["id"]) == r2_iceberg_table.rows


def test_pyiceberg_reload_table_from_catalog(r2_iceberg_table: WrittenTable) -> None:
    """A fresh load_table() call re-reads metadata from R2, not a cached handle."""
    reloaded = r2_iceberg_table.catalog.load_table(r2_iceberg_table.identifier)
    result = reloaded.scan().to_arrow().to_pylist()
    assert sorted(result, key=lambda row: row["id"]) == r2_iceberg_table.rows
