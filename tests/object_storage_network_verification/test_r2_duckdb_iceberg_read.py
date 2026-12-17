"""DuckDB httpfs/iceberg read of an R2-warehoused table (issue #115).

Uses the production common/duckdb_utils.create_duckdb_connection() helper
unchanged, with AWS_* pointed at R2, so this covers the same code path the
bronze-to-silver transforms take. The helper pins s3_url_style='path' for
RustFS and R2 serves path-style requests too, so nothing about it needs to
change to read an Iceberg table out of R2.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

from common.duckdb_utils import create_duckdb_connection

if TYPE_CHECKING:
    from tests.object_storage_network_verification.conftest import WrittenTable

pytestmark = pytest.mark.integration


def test_duckdb_iceberg_scan_reads_pyiceberg_written_rows(
    r2_credentials_as_aws_env: None, r2_iceberg_table: WrittenTable
) -> None:
    conn = create_duckdb_connection()
    try:
        result = conn.execute(
            "SELECT id, label FROM iceberg_scan(?) ORDER BY id;",
            [r2_iceberg_table.table.metadata_location],
        ).fetchall()
    finally:
        conn.close()

    expected = sorted((row["id"], row["label"]) for row in r2_iceberg_table.rows)
    assert result == expected
