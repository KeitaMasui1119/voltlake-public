"""Unit tests for the shared DuckDB connection helper.

Extracted from bronze_to_silver_jepx_spot_price.py (Phase 4 Step 4-0 of
docs/tasks/plan_occto_pipeline.md) so both JEPX and OCCTO's bronze-to-silver
modules can share the same S3/Iceberg extension setup.
"""

from __future__ import annotations

import duckdb
import pytest

from common.duckdb_utils import (
    _split_endpoint,
    create_duckdb_connection,
    fetch_row,
    iceberg_scan_relation,
)


def test_split_endpoint_returns_netloc_and_tls_flag_for_https_url():
    endpoint, use_ssl = _split_endpoint("https://storage.internal:9000")

    assert endpoint == "storage.internal:9000"
    assert use_ssl is True


def test_split_endpoint_returns_netloc_and_no_tls_for_http_url():
    endpoint, use_ssl = _split_endpoint("http://localhost:9000")

    assert endpoint == "localhost:9000"
    assert use_ssl is False


def test_split_endpoint_returns_bare_value_when_no_scheme():
    endpoint, use_ssl = _split_endpoint("localhost:9000")

    assert endpoint == "localhost:9000"
    assert use_ssl is False


def test_create_duckdb_connection_skips_s3_setup_when_disabled(monkeypatch):
    monkeypatch.delenv("AWS_ENDPOINT_URL", raising=False)

    conn = create_duckdb_connection(configure_s3=False)

    assert isinstance(conn, duckdb.DuckDBPyConnection)
    conn.close()


def _fail_connect(*args, **kwargs):
    raise AssertionError("env must be validated before connecting")


def test_create_duckdb_connection_raises_without_endpoint_url(monkeypatch):
    # The extension INSTALL needs network, so validation has to come first.
    monkeypatch.setattr(duckdb, "connect", _fail_connect)
    monkeypatch.delenv("AWS_ENDPOINT_URL", raising=False)

    with pytest.raises(ValueError, match="AWS_ENDPOINT_URL"):
        create_duckdb_connection(configure_s3=True)


def test_create_duckdb_connection_raises_without_credentials(monkeypatch):
    monkeypatch.setattr(duckdb, "connect", _fail_connect)
    monkeypatch.setenv("AWS_ENDPOINT_URL", "http://localhost:9000")
    monkeypatch.delenv("AWS_ACCESS_KEY_ID", raising=False)
    monkeypatch.delenv("AWS_SECRET_ACCESS_KEY", raising=False)

    with pytest.raises(ValueError, match="AWS_ACCESS_KEY_ID"):
        create_duckdb_connection(configure_s3=True)


def test_iceberg_scan_relation_quotes_a_plain_table_location():
    relation = iceberg_scan_relation("s3://jp-power-grid-dev/bronze/jma_forecast")

    assert relation == "iceberg_scan('s3://jp-power-grid-dev/bronze/jma_forecast')"


@pytest.mark.parametrize(
    "location",
    [
        "s3://bucket/t') UNION SELECT * FROM read_csv('/etc/passwd",
        "s3://bucket/t'; DROP TABLE x; --",
        "/local/path/table",
        "s3://bucket/a b",
        "",
    ],
)
def test_iceberg_scan_relation_rejects_anything_but_a_plain_s3_location(location):
    """The location can come from a CLI argument and is interpolated into SQL."""
    with pytest.raises(ValueError, match="table location"):
        iceberg_scan_relation(location)


@pytest.mark.parametrize(
    ("query", "params", "expected"),
    [
        ("SELECT count(*) FROM range(3)", None, (3,)),
        ("SELECT range FROM range(3) WHERE range = ?", [2], (2,)),
        ("SELECT 1 WHERE false", None, None),
    ],
)
def test_fetch_row_returns_the_first_row_and_leaves_the_connection_free(
    query, params, expected
):
    """DuckDB 2 refuses sql() while an execute() result is still unread."""
    conn = create_duckdb_connection(configure_s3=False)

    assert fetch_row(conn, query, params) == expected
    assert conn.sql("SELECT 1 AS a").fetchall() == [(1,)]


def test_a_cursor_stays_utc_while_the_parent_has_an_unread_result():
    """The dashboard gives each concurrent session a cursor of one connection."""
    conn = create_duckdb_connection(configure_s3=False)
    conn.execute("SELECT * FROM range(100000)").fetchmany(1)

    cursor = conn.cursor()

    assert cursor.sql("SELECT current_setting('TimeZone')").fetchall() == [("UTC",)]
